package httpsvc

// Toxiproxy ставит toxic на прокси kafka: сценарии 26 и 27.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"example.com/card-attrs/checks/internal/ports"
)

// Proxy стоит между шлюзом и брокером в overlay chaos.
const Proxy = "kafka"

// Toxiproxy недоступен чаще всего потому, что прогон запущен без overlay.
const chaosHint = "поднят ли overlay deploy/docker-compose.chaos.yml, make up-chaos?"

// Toxiproxy ходит в HTTP API Toxiproxy по адресу URL.
type Toxiproxy struct {
	URL  string
	HTTP *http.Client
}

var _ ports.Faults = (*Toxiproxy)(nil)

func (c *Toxiproxy) toxics(ctx context.Context, method, suffix string, body any) (int, []byte, error) {
	r, err := Do(ctx, c.HTTP, method, fmt.Sprintf("%s/proxies/%s/toxics%s", c.URL, Proxy, suffix), body, nil)
	return r.Status, r.Body, err
}

// Add создаёт toxic на прокси kafka: POST /proxies/kafka/toxics.
func (c *Toxiproxy) Add(ctx context.Context, name, typ, stream string, attrs map[string]any) error {
	body := map[string]any{"name": name, "type": typ, "stream": stream, "toxicity": 1.0, "attributes": attrs}
	status, b, err := c.toxics(ctx, http.MethodPost, "", body)
	if err != nil {
		return fmt.Errorf("toxiproxy %s: %w (%s)", c.URL, err, chaosHint)
	}
	if status >= 300 {
		return fmt.Errorf("toxiproxy: создание toxic %s: %d %s", name, status, bytes.TrimSpace(b))
	}
	return nil
}

// Delete удаляет toxic; отсутствующий toxic не ошибка.
func (c *Toxiproxy) Delete(ctx context.Context, name string) error {
	status, b, err := c.toxics(ctx, http.MethodDelete, "/"+name, nil)
	if err != nil {
		return err
	}
	if status >= 300 && status != http.StatusNotFound {
		return fmt.Errorf("toxiproxy: удаление toxic %s: %d %s", name, status, bytes.TrimSpace(b))
	}
	return nil
}

// Ready проверяет доступность Toxiproxy и снимает все toxic, которые мог
// оставить прерванный прогон.
func (c *Toxiproxy) Ready(ctx context.Context) error {
	status, b, err := c.toxics(ctx, http.MethodGet, "", nil)
	if err != nil {
		return fmt.Errorf("toxiproxy %s: %w (%s)", c.URL, err, chaosHint)
	}
	if status != 200 {
		return fmt.Errorf("toxiproxy: список toxic: код %d (%s)", status, chaosHint)
	}
	var toxics []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(b, &toxics); err != nil {
		return err
	}
	for _, t := range toxics {
		if err := c.Delete(ctx, t.Name); err != nil {
			return err
		}
	}
	return nil
}
