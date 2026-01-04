package main

import (
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	address     = "localhost:8080"
	numRequests = 1000
	concurrency = 50
	timeout     = 2 * time.Second
)

func sendRequest(
	wg *sync.WaitGroup,
	jobs <-chan int,
	latencies chan<- time.Duration,
	errorCount *int64,
) {
	defer wg.Done()

	for range jobs {
		start := time.Now()

		conn, err := net.DialTimeout("tcp", address, timeout)
		if err != nil {
			atomic.AddInt64(errorCount, 1)
			continue
		}

		_ = conn.SetDeadline(time.Now().Add(timeout))

		request := "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"
		if _, err := conn.Write([]byte(request)); err != nil {
			atomic.AddInt64(errorCount, 1)
			conn.Close()
			continue
		}

		buf := make([]byte, 1024)
		if _, err := conn.Read(buf); err != nil {
			atomic.AddInt64(errorCount, 1)
			conn.Close()
			continue
		}

		conn.Close()
		latencies <- time.Since(start)
	}
}

func percentile(data []time.Duration, p float64) time.Duration {
	if len(data) == 0 {
		return 0
	}
	index := int(float64(len(data)) * p)
	if index >= len(data) {
		index = len(data) - 1
	}
	return data[index]
}

func main() {
	start := time.Now()

	jobs := make(chan int, numRequests)
	latencies := make(chan time.Duration, numRequests)

	var wg sync.WaitGroup
	var errorCount int64

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go sendRequest(&wg, jobs, latencies, &errorCount)
	}

	for i := 0; i < numRequests; i++ {
		jobs <- i
	}
	close(jobs)

	wg.Wait()
	close(latencies)

	var results []time.Duration
	for l := range latencies {
		results = append(results, l)
	}

	totalTime := time.Since(start)
	success := len(results)

	sort.Slice(results, func(i, j int) bool {
		return results[i] < results[j]
	})

	fmt.Println("==== Benchmark Result ====")
	fmt.Println("Total requests :", numRequests)
	fmt.Println("Concurrency    :", concurrency)
	fmt.Println("Successful     :", success)
	fmt.Println("Errors         :", errorCount)
	fmt.Println("Total time     :", totalTime)
	fmt.Printf("RPS            : %.2f\n", float64(success)/totalTime.Seconds())

	fmt.Println("\nLatency:")
	fmt.Println("  P50 :", percentile(results, 0.50))
	fmt.Println("  P90 :", percentile(results, 0.90))
	fmt.Println("  P99 :", percentile(results, 0.99))
}
