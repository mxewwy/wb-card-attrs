// Команда healthcheck: минимальный HTTP-пробник для docker healthcheck в
// distroless-образе, где нет curl и wget.
package main

import (
	"context"
	"net/http"
	"os"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		os.Exit(2)
	}
	os.Exit(probe(os.Args[1]))
}

// probe возвращает код выхода: 0, если адрес ответил кодом меньше 400 за 2 секунды, иначе 1.
func probe(url string) int {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 1
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return 1
	}
	return 0
}
