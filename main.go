package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"
	"time"
)

type Result struct {
	Proxy   string
	Success bool
	Latency time.Duration
}

var (
	sharedTransport = &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   3 * time.Second,
		ResponseHeaderTimeout: 3 * time.Second,
		MaxIdleConns:          100,
		IdleConnTimeout:       100 * time.Second,
	}
	sharedClient = &http.Client{
		Transport: sharedTransport,
		Timeout:   10 * time.Second,
	}
)

func worker(jobs <-chan string, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	transport := &http.Transport{
		TLSHandshakeTimeout: 3 * time.Second,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second,
	}

	for proxyAddr := range jobs {
		proxyURL, err := url.Parse("http://" + proxyAddr)
		if err != nil {
			results <- Result{Proxy: proxyAddr, Success: false}
			continue
		}

		transport.Proxy = http.ProxyURL(proxyURL)

		start := time.Now()
		resp, err := client.Get("https://pool.proxyspace.pro")

		if err != nil {
			results <- Result{Proxy: proxyAddr, Success: false}
			continue
		}

		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		if resp.StatusCode == 200 {
			results <- Result{Proxy: proxyAddr, Success: true, Latency: time.Since(start)}
		} else {
			results <- Result{Proxy: proxyAddr, Success: false}
		}
	}
}
func main() {
	proxies := loadProxies("proxies.txt")
	fmt.Printf("Loaded %d proxies.\n", len(proxies))

	numWorkers := 128

	jobs := make(chan string, len(proxies))
	results := make(chan Result, len(proxies))
	var wg sync.WaitGroup

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go worker(jobs, results, &wg)
	}

	for _, p := range proxies {
		jobs <- p
	}
	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	var totalAlive, totalDead int
	for res := range results {
		if res.Success {
			fmt.Printf("\033[32m[ALIVE]\033[0m %s - %v\n", res.Proxy, res.Latency)
			totalAlive++
		} else {
			// fmt.Printf("[DEAD] %s\n", res.Proxy)
			totalDead++
		}
	}

	fmt.Printf("\nDone! Alive: %d | Dead: %d\n", totalAlive, totalDead)
}

func loadProxies(path string) []string {
	file, _ := os.Open(path)
	defer file.Close()
	var p []string
	s := bufio.NewScanner(file)
	for s.Scan() {
		p = append(p, s.Text())
	}
	return p
}
