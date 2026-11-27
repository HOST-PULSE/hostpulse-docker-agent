package services

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"
)
// APIClient — готовый клиент с автовыбором ближайшего Edge-узла для всего пакета services
var APIClient *http.Client = &http.Client{Timeout: 10 * time.Second}

// EdgeRouter управляет выбором ближайшего живого Edge-узла и прозрачно подменяет хост в HTTP-запросах
type EdgeRouter struct {
	scheme      string
	baseHost    string
	candidates  []string
	activeHost  atomic.Value // хранит string (текущий лучший хост)
	activeRTT   atomic.Int64 // хранит время ответа текущего узла в наносекундах
	pingClient  *http.Client
	baseTransport http.RoundTripper
	probeMu       sync.Mutex
}

// NewEdgeRouter создает роутер, выполняет первый синхронный замер пинга и запускает фоновый мониторинг
func NewEdgeRouter(rawURL string, nodeCount int, checkInterval time.Duration) *EdgeRouter {
	if !strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://") {
		rawURL = "https://" + rawURL
	}

	parsed, err := url.Parse(rawURL)
	scheme := "https"
	baseHost := "dev3.hostpulse.link"
	if err == nil && parsed.Host != "" {
		if parsed.Scheme != "" {
			scheme = parsed.Scheme
		}
		baseHost = parsed.Host
	}

	// Генерируем список кандидатов: api1.<baseHost> ... apiN.<baseHost>
	candidates := make([]string, 0, nodeCount)
	for i := 1; i <= nodeCount; i++ {
		candidates = append(candidates, fmt.Sprintf("api%d.%s", i, baseHost))
	}

	er := &EdgeRouter{
		scheme:        scheme,
		baseHost:      baseHost,
		candidates:    candidates,
		baseTransport: http.DefaultTransport,
		pingClient: &http.Client{
			Timeout: 1500 * time.Millisecond, // жесткий таймаут пинга 1.5 сек
			Transport: &http.Transport{
				DisableKeepAlives: true, // каждый пинг открывает честное соединение для точного RTT
			},
		},
	}

	// По умолчанию ставим базовый хост (фолбэк, если все api1..api6 недоступны)
	er.activeHost.Store(baseHost)
	er.activeRTT.Store(int64(10 * time.Second))

	// 1. Синхронный замер при старте, чтобы первый же запрос полетел на лучший узел
	er.probeAndSelect()

	// 2. Фоновая горутина периодической проверки
	go er.backgroundLoop(checkInterval)

	return er
}

func InitEdgeClient(rawURL string, nodeCount int, checkInterval time.Duration) *EdgeRouter {
	router := NewEdgeRouter(rawURL, nodeCount, checkInterval)
	APIClient = router.NewHTTPClient(10 * time.Second)
	return router
}

// NewHTTPClient возвращает готовый *http.Client, который автоматически маршрутизирует запросы на лучший узел
func (er *EdgeRouter) NewHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: er, // EdgeRouter реализует интерфейс http.RoundTripper
	}
}

// GetActiveHost возвращает текущий выбранный хост (для логов или отладки)
func (er *EdgeRouter) GetActiveHost() string {
	if v := er.activeHost.Load(); v != nil {
		return v.(string)
	}
	return er.baseHost
}

// RoundTrip перехватывает любой исходящий HTTP-запрос и подменяет Host на лучший живой узел
func (er *EdgeRouter) RoundTrip(req *http.Request) (*http.Response, error) {
	// Клонируем запрос (требование спецификации http.RoundTripper — нельзя мутировать исходный req)
	clonedReq := req.Clone(req.Context())

	// Подменяем хост только если запрос идет на наш целевой домен
	if clonedReq.URL.Host == er.baseHost {
		bestHost := er.GetActiveHost()
		clonedReq.URL.Scheme = er.scheme
		clonedReq.URL.Host = bestHost
		clonedReq.Host = bestHost // важно для корректного SNI / TLS и заголовка Host в Fiber
	}

	resp, err := er.baseTransport.RoundTrip(clonedReq)

	// Мгновенный Failover: если выбранный узел внезапно отвалился прямо во время рабочего запроса,
	// запускаем внеочередную перепроверку в фоне
	if err != nil && clonedReq.URL.Host != er.baseHost {
		go er.probeAndSelect()
	}

	return resp, err
}

func (er *EdgeRouter) backgroundLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for range ticker.C {
		er.probeAndSelect()
	}
}

type probeResult struct {
	host      string
	rtt       time.Duration
	alive     bool
	edgeNode  string
}

func (er *EdgeRouter) probeAndSelect() {
	if !er.probeMu.TryLock() {
		return
	}
	defer er.probeMu.Unlock()

	results := make([]probeResult, len(er.candidates))
	var wg sync.WaitGroup

	// Параллельно опрашиваем все api1..api6
	for i, host := range er.candidates {
		wg.Add(1)
		go func(idx int, targetHost string) {
			defer wg.Done()
			pingURL := fmt.Sprintf("%s://%s/ping", er.scheme, targetHost)

			start := time.Now()
			resp, err := er.pingClient.Get(pingURL)
			rtt := time.Since(start)

			if err != nil {
				return
			}
			defer resp.Body.Close()

			// Наш gateway на /ping возвращает 204 No Content (или 200 OK)
			if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK {
				results[idx] = probeResult{
					host:     targetHost,
					rtt:      rtt,
					alive:    true,
					edgeNode: resp.Header.Get("X-Edge-Node"),
				}
			}
		}(i, host)
	}

	wg.Wait()

	currentHost := er.GetActiveHost()
	currentAlive := false
	var currentNewRTT time.Duration

	var bestCandidate *probeResult

	for i := range results {
		res := &results[i]
		if !res.alive {
			continue
		}
		if res.host == currentHost {
			currentAlive = true
			currentNewRTT = res.rtt
		}
		if bestCandidate == nil || res.rtt < bestCandidate.rtt {
			bestCandidate = res
		}
	}

	// Если ни один из api1..api6 не ответил — откатываемся на базовый хост
	if bestCandidate == nil {
		if currentHost != er.baseHost {
			fmt.Printf(" [⚠️ EDGE ROUTER] Все узлы api1..api%d недоступны! Переключение на фолбэк: %s\n", len(er.candidates), er.baseHost)
			er.activeHost.Store(er.baseHost)
			er.activeRTT.Store(int64(10 * time.Second))
		}
		return
	}

	// Если текущий узел умер или мы сейчас на фолбэке — переключаемся немедленно
	if !currentAlive || currentHost == er.baseHost {
		er.switchNode(bestCandidate)
		return
	}

	// Обновляем актуальный RTT текущего живого узла
	er.activeRTT.Store(int64(currentNewRTT))

	// Гистерезис: переключаемся на другой живой узел только если он быстрее текущего минимум на 25% И на 15мс
	// (защита от постоянных прыжков при разнице в 1-2 мс)
	if bestCandidate.host != currentHost {
		improvement := currentNewRTT - bestCandidate.rtt
		if improvement > 15*time.Millisecond && float64(bestCandidate.rtt) < float64(currentNewRTT)*0.75 {
			er.switchNode(bestCandidate)
		}
	}
}

func (er *EdgeRouter) switchNode(target *probeResult) {
	nodeInfo := ""
	if target.edgeNode != "" {
		nodeInfo = fmt.Sprintf(" [%s]", target.edgeNode)
	}
	fmt.Printf(" 🌐 [EDGE ROUTER] Активный шлюз: %s%s (пинг: %v)\n",
		target.host, nodeInfo, target.rtt.Round(time.Millisecond))

	er.activeHost.Store(target.host)
	er.activeRTT.Store(int64(target.rtt))
}

// DoRequest выполняет HTTP-запрос через APIClient с индивидуальным таймаутом
func DoRequest(req *http.Request, timeout time.Duration) (*http.Response, error) {
	ctx, cancel := context.WithTimeout(req.Context(), timeout)
	// Важно: cancel нельзя вызывать через defer здесь, иначе тело ответа (resp.Body)
	// закроется до того, как вызывающий код успеет его прочитать!
	// Поэтому оборачиваем Body или вызываем cancel при ошибке.
	reqWithTimeout := req.WithContext(ctx)

	resp, err := APIClient.Do(reqWithTimeout)
	if err != nil {
		cancel()
		return nil, err
	}

	resp.Body = &cancelOnCloseBody{
		ReadCloser: resp.Body,
		cancel:     cancel,
	}
	return resp, nil
}

type cancelOnCloseBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelOnCloseBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}
