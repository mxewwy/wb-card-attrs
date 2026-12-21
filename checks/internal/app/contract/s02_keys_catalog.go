package contract

import (
	"context"
	"encoding/json"
	"fmt"

	"example.com/card-attrs/internal/dataset"
)

// Сценарий 2 keys_catalog, этап 2: GET /v1/keys отдаёт каталог из таблицы
// контракта, раздел 2.
func s02KeysCatalog(ctx context.Context, e *Env) error {
	r, err := e.Svc.Get(ctx, "/v1/keys")
	if err != nil {
		return fmt.Errorf("GET /v1/keys: %w", err)
	}
	if r.Status != 200 {
		return fmt.Errorf("GET /v1/keys: код %d, ожидался 200", r.Status)
	}
	var keys []struct {
		Key, Type, Encoding, Description, Source string
	}
	if err := json.Unmarshal(r.Body, &keys); err != nil {
		return fmt.Errorf("каталог не массив объектов: %w", err)
	}
	if len(keys) != 4 {
		return fmt.Errorf("в каталоге %d элементов, ожидалось 4", len(keys))
	}
	want := map[string][3]string{}
	for _, k := range dataset.Keys() {
		want[k.Name] = [3]string{string(k.Type), string(k.Encoding), k.Source}
	}
	seen := map[string]bool{}
	for _, k := range keys {
		w, ok := want[k.Key]
		if !ok || seen[k.Key] {
			return fmt.Errorf("неизвестный или повторный ключ %q в каталоге", k.Key)
		}
		seen[k.Key] = true
		if got := [3]string{k.Type, k.Encoding, k.Source}; got != w {
			return fmt.Errorf("ключ %s: type, encoding, source %q, ожидалось %q", k.Key, got, w)
		}
		if k.Description == "" {
			return fmt.Errorf("ключ %s: пустой description", k.Key)
		}
	}
	return nil
}
