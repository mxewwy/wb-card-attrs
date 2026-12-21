// Package httpsvc ходит по HTTP от имени проверок: в API и /metrics сервиса
// (батч раскодируется с проверкой формы колонок, контракт, раздел 2) и в HTTP
// API Toxiproxy.
package httpsvc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"example.com/card-attrs/checks/internal/ports"
)

// Client ходит в HTTP API сервиса по адресу App.
type Client struct {
	App  string
	HTTP *http.Client
}

var _ ports.Service = (*Client)(nil)

// New возвращает клиент сервиса; адрес без завершающей косой черты.
func New(app string, hc *http.Client) *Client {
	return &Client{App: strings.TrimRight(app, "/"), HTTP: hc}
}

// Do выполняет запрос по полному адресу: тело []byte и string как есть,
// остальное в JSON. Ответ читается целиком, Elapsed это время до конца тела.
func Do(ctx context.Context, hc *http.Client, method, url string, body any, hdr map[string]string) (ports.Response, error) {
	var rd io.Reader
	switch b := body.(type) {
	case nil:
	case []byte:
		rd = bytes.NewReader(b)
	case string:
		rd = strings.NewReader(b)
	default:
		j, err := json.Marshal(b)
		if err != nil {
			return ports.Response{}, err
		}
		rd = bytes.NewReader(j)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return ports.Response{}, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	start := time.Now()
	resp, err := hc.Do(req)
	if err != nil {
		return ports.Response{}, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return ports.Response{}, err
	}
	elapsed := time.Since(start)
	h := make(map[string]string, len(resp.Header))
	for k, v := range resp.Header {
		if len(v) > 0 {
			h[k] = v[0]
		}
	}
	return ports.Response{Status: resp.StatusCode, Body: b, Header: h, Elapsed: elapsed}, nil
}

func (c *Client) Get(ctx context.Context, path string) (ports.Response, error) {
	return Do(ctx, c.HTTP, http.MethodGet, c.App+path, nil, nil)
}

func (c *Client) Post(ctx context.Context, path string, body any, hdr map[string]string) (ports.Response, error) {
	return Do(ctx, c.HTTP, http.MethodPost, c.App+path, body, hdr)
}

func (c *Client) ErrorCode(b []byte) (code string, details int) {
	var eb struct {
		Error struct {
			Code    string            `json:"code"`
			Details []json.RawMessage `json:"details"`
		} `json:"error"`
	}
	_ = json.Unmarshal(b, &eb) // тело не по схеме ошибки даёт пустой код, его и сравнивает сценарий
	return eb.Error.Code, len(eb.Error.Details)
}

func (c *Client) Health(ctx context.Context) (int, ports.Health, error) {
	var h ports.Health
	r, err := c.Get(ctx, "/health")
	if err != nil {
		return 0, h, err
	}
	_ = json.Unmarshal(r.Body, &h) // тело не по схеме даёт пустые поля, их и сравнивает сценарий
	return r.Status, h, nil
}

func (c *Client) State(ctx context.Context, article int64) (ports.ArticleState, bool, error) {
	var st ports.ArticleState
	r, err := c.Get(ctx, fmt.Sprintf("/v1/articles/%d/state", article))
	if err != nil {
		return st, false, err
	}
	if r.Status == 404 {
		if code, _ := c.ErrorCode(r.Body); code != "not_found" {
			return st, false, fmt.Errorf("состояние %d: 404 с кодом %q, ожидался not_found", article, code)
		}
		return st, false, nil
	}
	if r.Status != 200 {
		return st, false, fmt.Errorf("состояние %d: код %d: %.200s", article, r.Status, r.Body)
	}
	if err := json.Unmarshal(r.Body, &st); err != nil {
		return st, false, fmt.Errorf("состояние %d: %w", article, err)
	}
	return st, true, nil
}

func (c *Client) Batch(ctx context.Context, articles []int64, keys []string) (*ports.Batch, error) {
	body := map[string]any{"articles": articles}
	if keys != nil {
		body["keys"] = keys
	}
	r, err := c.Post(ctx, ports.BatchRoute, body, nil)
	if err != nil {
		return nil, err
	}
	if r.Status != 200 {
		return nil, fmt.Errorf("батч: код %d, ожидался 200: %.200s", r.Status, r.Body)
	}
	d, err := DecodeBatch(r.Body)
	if err != nil {
		return nil, err
	}
	d.Raw = r
	return d, nil
}
