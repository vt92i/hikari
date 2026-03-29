package main

import (
	"bufio"
	"fmt"
	"log"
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

func worker(id int, jobs <-chan string, results chan<- Result, wg *sync.WaitGroup) {
	_ = id

	defer wg.Done()

	for proxyAddr := range jobs {
		start := time.Now()

		proxyURL, _ := url.Parse("http://" + proxyAddr)
		transport := &http.Transport{Proxy: http.ProxyURL(proxyURL)}
		client := &http.Client{
			Transport: transport,
			Timeout:   10 * time.Second,
		}

		resp, err := client.Get("http://pool.proxyspace.pro")

		if err != nil || resp.StatusCode != 200 {
			results <- Result{Proxy: proxyAddr, Success: false}
		} else {
			results <- Result{Proxy: proxyAddr, Success: true, Latency: time.Since(start)}
			resp.Body.Close()
		}
	}
}

func main() {
	file, err := os.Open("proxies.txt")
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	var proxies []string

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		proxies = append(proxies, scanner.Text())
	}

	if err := scanner.Err(); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Loaded %d proxies.\n", len(proxies))

	numWorkers := 64

	totalAlive := 0
	totalDead := 0

	jobs := make(chan string, len(proxies))
	results := make(chan Result, len(proxies))
	var wg sync.WaitGroup

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go worker(w, jobs, results, &wg)
	}

	for _, p := range proxies {
		jobs <- p
	}
	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	for res := range results {
		if res.Success {
			fmt.Printf("%s - %v\n", res.Proxy, res.Latency)
			totalAlive++
		} else {
			fmt.Printf("%s - DEAD\n", res.Proxy)
			totalDead++
		}
	}

	fmt.Println("Total ALIVE:", totalAlive)
	fmt.Println("Total DEAD:", totalDead)
}
