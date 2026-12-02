package main

import (
	"fmt"
	"net/http"
	"sync"
	"time"
)

type Result struct {
	URL        string
	StatusCode int
	Duration   time.Duration
	Err        error
}

type Checker interface {
	Check(url string) Result
}

type HTTPChecker struct {
	client *http.Client
}

func (h *HTTPChecker) Check(url string) Result {
	start := time.Now()
	resp, err := h.client.Get(url)
	elapsed := time.Since(start)

	if err != nil {
		return Result{URL: url, Duration: elapsed, Err: err}
	}

	defer resp.Body.Close()

	return Result{URL: url, StatusCode: resp.StatusCode, Duration: elapsed}
}

func printResult(r Result) {
	if r.Err != nil {
		fmt.Printf("-> %s: Помилка (%v)\n", r.URL, r.Err)
	} else {
		fmt.Printf("-> %s: Status %d %s (час: %v)\n",
			r.URL, r.StatusCode, http.StatusText(r.StatusCode), r.Duration)
	}
}

func runSequential(c Checker, urls []string) time.Duration {
	start := time.Now()
	for _, u := range urls {
		printResult(c.Check(u))
	}
	return time.Since(start)
}

type Stats struct {
	mu      sync.Mutex
	Total   int
	Success int
	Errors  int
}

func (s *Stats) Add(r Result) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.Total++
	if r.Err != nil {
		s.Errors++
	} else if r.StatusCode == http.StatusOK {
		s.Success++
	}
}

func runMutex(c Checker, urls []string) (*Stats, time.Duration) {
	start := time.Now()
	stats := &Stats{}
	var wg sync.WaitGroup

	for _, u := range urls {
		wg.Add(1)
		go func(url string) {
			defer wg.Done()
			r := c.Check(url)
			printResult(r)
			stats.Add(r)
		}(u)
	}

	wg.Wait()
	return stats, time.Since(start)
}

func runChannels(c Checker, urls []string) ([]Result, time.Duration) {
	start := time.Now()
	resultsChan := make(chan Result, len(urls))
	var wg sync.WaitGroup

	for _, u := range urls {
		wg.Add(1)
		go func(url string) {
			defer wg.Done()
			resultsChan <- c.Check(url)
		}(u)
	}

	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	var results []Result
	for res := range resultsChan {
		printResult(res)
		results = append(results, res)
	}

	return results, time.Since(start)
}

func main() {
	var checker Checker = &HTTPChecker{client: &http.Client{Timeout: 5 * time.Second}}

	urls := []string{
		"https://go.dev",
		"https://github.com",
		"https://httpbin.org/status/404",
		"https://invalid-fake-host-test.org",
	}

	fmt.Println("=== HTTP URL Health Checker ===")

	fmt.Println("\n[Рівень 1: послідовна перевірка...]")
	seqTime := runSequential(checker, urls)

	fmt.Println("\n[Рівень 2: горутини + Mutex...]")
	stats, mutexTime := runMutex(checker, urls)
	fmt.Printf("Mutex-статистика: всього=%d, успішних=%d, помилок=%d\n",
		stats.Total, stats.Success, stats.Errors)

	fmt.Println("\n[Рівень 3: горутини + канали...]")
	results, chanTime := runChannels(checker, urls)

	success, netErrors, other := 0, 0, 0
	for _, r := range results {
		switch {
		case r.Err != nil:
			netErrors++
		case r.StatusCode == http.StatusOK:
			success++
		default:
			other++
		}
	}

	fmt.Println("\n==========================================")
	fmt.Println("ПІДСУМКОВИЙ ЗВІТ МОНІТОРИНГУ:")
	fmt.Printf("- Усього перевірено адрес: %d\n", len(results))
	fmt.Printf("- Успішних з'єднань (200): %d\n", success)
	fmt.Printf("- Інші HTTP-статуси: %d\n", other)
	fmt.Printf("- Мережевих помилок: %d\n", netErrors)
	fmt.Printf("- Час послідовно: %v\n", seqTime)
	fmt.Printf("- Час (mutex):    %v\n", mutexTime)
	fmt.Printf("- Час (канали):   %v\n", chanTime)
	fmt.Printf("- Прискорення: %.1fx\n", float64(seqTime)/float64(chanTime))
	fmt.Println("==========================================")
}
