package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"

	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/event"
	"example.com/card-attrs/gateway/internal/ports"
)

// maxBodyBytes ограничивает тело запроса батча: 1000 артикулов занимают около
// 10 КБ, так что 1 МиБ оставляет запас в два порядка.
const maxBodyBytes = 1 << 20

// batchRequest уже прошёл проверку.
type batchRequest struct {
	articles []int64
	keys     []int // номера колонок каталога в порядке запроса
}

// requestError несёт код отказа из контракта и детали для тела ответа.
type requestError struct {
	code    string
	message string
	details []errorDetail
}

func validation(field, issue string) *requestError {
	return &requestError{code: codeValidation, message: "request validation failed", details: []errorDetail{{Field: field, Issue: issue}}}
}

func (e *requestError) write(w http.ResponseWriter) {
	writeError(w, http.StatusBadRequest, e.code, e.message, e.details)
}

// parseBatch разбирает и проверяет тело запроса: JSON, articles, размер,
// затем артикулы и ключи. Код при нескольких нарушениях контракт не фиксирует.
func parseBatch(body []byte, batchMax int) (*batchRequest, *requestError) {
	var raw struct {
		Articles any `json:"articles"`
		Keys     any `json:"keys"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber() // иначе 30000101.5 и 30000101 неразличимы после разбора в float64
	if err := dec.Decode(&raw); err != nil {
		return nil, validation("body", "invalid JSON")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, validation("body", "invalid JSON")
	}

	if raw.Articles == nil {
		return nil, &requestError{code: codeEmptyBatch, message: "articles must contain at least one article"}
	}
	items, ok := raw.Articles.([]any)
	if !ok {
		return nil, validation("articles", "must be an array of integers")
	}
	if len(items) == 0 {
		return nil, &requestError{code: codeEmptyBatch, message: "articles must contain at least one article"}
	}
	if len(items) > batchMax {
		return nil, &requestError{
			code: codeTooLarge, message: fmt.Sprintf("batch must contain at most %d articles", batchMax),
			details: []errorDetail{{Field: "articles", Issue: fmt.Sprintf("got %d, limit %d", len(items), batchMax)}},
		}
	}
	req := &batchRequest{articles: make([]int64, len(items))}
	seen := make(map[int64]struct{}, len(items))
	for i, item := range items {
		num, _ := item.(json.Number) // не число: пустая строка, integer её отвергнет
		article, ok := integer(num)
		if !ok {
			return nil, validation(fmt.Sprintf("articles[%d]", i), "must be an integer")
		}
		if article < event.MinArticle || article > event.MaxArticle {
			return nil, validation(fmt.Sprintf("articles[%d]", i), fmt.Sprintf("must be from %d to %d", event.MinArticle, event.MaxArticle))
		}
		if _, dup := seen[article]; dup {
			return nil, validation(fmt.Sprintf("articles[%d]", i), fmt.Sprintf("duplicate article %d", article))
		}
		seen[article] = struct{}{}
		req.articles[i] = article
	}

	var names []any
	if raw.Keys != nil {
		if names, ok = raw.Keys.([]any); !ok {
			return nil, validation("keys", "must be an array of key names")
		}
	}
	if len(names) > catalog.MaxKeysPerRequest {
		return nil, validation("keys", fmt.Sprintf("got %d, limit %d", len(names), catalog.MaxKeysPerRequest))
	}
	if len(names) == 0 { // пустой или отсутствующий keys означает все ключи каталога
		for i := range catalog.Keys() {
			req.keys = append(req.keys, i)
		}
		return req, nil
	}
	used := make(map[int]bool, len(names))
	for i, item := range names {
		name, ok := item.(string)
		if !ok {
			return nil, validation(fmt.Sprintf("keys[%d]", i), "must be a string")
		}
		col, ok := catalog.Index(name)
		if !ok {
			return nil, validation(fmt.Sprintf("keys[%d]", i), "unknown key "+name)
		}
		if used[col] {
			return nil, validation(fmt.Sprintf("keys[%d]", i), "duplicate key "+name)
		}
		used[col] = true
		req.keys = append(req.keys, col)
	}
	return req, nil
}

// integer читает JSON-число как целое: 30000101 и 3.0000101e7 целые,
// 30000101.5 нет.
func integer(n json.Number) (int64, bool) {
	if v, err := strconv.ParseInt(n.String(), 10, 64); err == nil {
		return v, true
	}
	f, err := n.Float64()
	if err != nil || f != math.Trunc(f) || math.Abs(f) > 1<<53 {
		return 0, false
	}
	return int64(f), true
}

// encodeBatch собирает тело ответа из колонок ядра. Один Lookup читает одно
// представление, поэтому ответ согласован по артикулу.
func encodeBatch(req *batchRequest, resp ports.LookupResult) (body []byte, notFound int, counts ports.BatchCells) {
	n := len(req.articles)
	b := make([]byte, 0, 64+n*12*(1+len(req.keys)))
	b = append(b, `{"articles":[`...)
	for p, article := range req.articles {
		if p > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, article, 10)
	}
	b = append(b, `],"not_found":`...)
	b = appendPositions(b, resp.NotFound)
	notFound = len(resp.NotFound)
	b = append(b, `,"cols":{`...)
	for i, col := range req.keys {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendString(b, catalog.Keys()[col].Name)
		b = append(b, ':')
		c := resp.Columns[i]
		b = appendColumn(b, c)
		countCells(&counts, c, n, notFound)
	}
	b = append(b, "}}"...)
	return b, notFound, counts
}

// handleBatch обслуживает POST /v1/attrs/batch.
func (d Deps) handleBatch(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status, articles, keys, notFound, size := http.StatusOK, 0, 0, 0, 0
	defer func() {
		ports.Logger(r.Context()).Info("batch", "event", ports.EventBatch, "request_id", requestID(r.Context()), "articles", articles, "keys", keys,
			"not_found", notFound, "status", status, "bytes", size, "duration_ms", float64(time.Since(start).Microseconds())/1000)
	}()

	if d.notReady(w) {
		status = http.StatusServiceUnavailable
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		status = http.StatusBadRequest
		validation("body", "cannot read body or body is too large").write(w)
		return
	}
	req, rerr := parseBatch(body, d.BatchMax)
	if rerr != nil {
		status = http.StatusBadRequest
		rerr.write(w)
		return
	}
	articles, keys = len(req.articles), len(req.keys)

	resp, err := d.Query.Batch(r.Context(), req.articles, req.keys)
	if err != nil {
		status = coreError(w, err)
		return
	}
	out, missing, counts := encodeBatch(req, resp)
	notFound, size = missing, len(out)

	d.Metrics.ObserveBatch(articles, size, counts)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(size))
	w.WriteHeader(status)
	_, _ = w.Write(out)
}
