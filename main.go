package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

type URLdata struct {
	URL    string
	Status int
	Size   int
	Err    error
}

func URLTraversal(urlSlice []string, maxCocurrent int, timeoute time.Duration, result chan URLdata) {
	var wg sync.WaitGroup
	urlCh := make(chan string)
	ctx, cancel := context.WithTimeout(context.Background(), timeoute)

	for i := 0; i < maxCocurrent; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case urlI, ok := <-urlCh:
					if !ok {
						return
					}
					resp, err := http.Get(urlI)
					if err != nil {
						result <- URLdata{
							URL: urlI,
							Err: err,
						}
						continue
					}

					body, err := io.ReadAll(resp.Body)
					if err != nil {
						result <- URLdata{
							URL: urlI,
							Err: err,
						}
						resp.Body.Close()
						continue
					}
					resp.Body.Close()

					result <- URLdata{
						URL:    urlI,
						Status: resp.StatusCode,
						Size:   len(body),
					}

				case <-ctx.Done():
					return
				}
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(urlCh)
		for _, url := range urlSlice {
			select {
			case urlCh <- url:
				continue
			case <-ctx.Done():
				return
			}
		}
	}()

	go func() {
		wg.Wait()
		close(result)
		cancel()
	}()
}

func main() {
	urlSlice := []string{"https://go.dev", // 200 OK, быстрый
		"https://example.com",                          // 200 OK, быстрый
		"https://api.github.com",                       // 200 OK, быстрый
		"https://httpbin.org/get",                      // 200 OK
		"https://httpbin.org/status/404",               // 404 Not Found (проверка статус-кода, ошибки не будет)
		"https://httpbin.org/status/500",               // 500 Internal Server Error
		"https://httpbin.org/delay/10",                 // Задержка 10 сек (твой таймаут в 5 сек должен прервать это)
		"https://nonexistent-domain-xyz-12345.com",     // Ошибка DNS (сеть недоступна)
		"https://jsonplaceholder.typicode.com/todos/1", // 200 OK, JSON
		"https://www.wikipedia.org",                    // 200 OK
	}

	maxConcurrent := 5
	timeout := 5 * time.Second

	result := make(chan URLdata)

	URLTraversal(urlSlice, maxConcurrent, timeout, result)

	for res := range result {
		fmt.Println(res)
	}
}
