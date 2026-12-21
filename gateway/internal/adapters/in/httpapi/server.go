// Package httpapi это HTTP-слой сервиса (контракт, раздел 2): разбор запросов
// и JSON. Вызовы ядра идут через app/query.
package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"example.com/card-attrs/gateway/internal/app/health"
	"example.com/card-attrs/gateway/internal/app/query"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/event"
	"example.com/card-attrs/gateway/internal/ports"
)

// Deps собирает зависимости HTTP-слоя.
type Deps struct {
	Query          *query.Service // сценарии батча и состояния артикула
	Health         *health.State  // отчёт /health
	Metrics        ports.Metrics
	MetricsHandler http.Handler // GET /metrics
	BatchMax       int
}

// coreError отвечает на ошибку чтения 503 not_ready. Не 500: OpenAPI даёт
// батчу и состоянию артикула только 503, а ответ не по протоколу такой же
// отказ ядра, как недоступность. В лог отказ пишет сценарий.
func coreError(w http.ResponseWriter, err error) int {
	msg := "core is unavailable"
	switch {
	case errors.Is(err, query.ErrNotReady):
		msg = "dataset is loading"
	case errors.Is(err, ports.ErrProtocolViolation):
		msg = "core returned an invalid response"
	}
	writeError(w, http.StatusServiceUnavailable, codeNotReady, msg, nil)
	return http.StatusServiceUnavailable
}

// Коды ошибок из openapi.yaml.
const (
	codeValidation = "validation_error"
	codeTooLarge   = "too_large"
	codeEmptyBatch = "empty_batch"
	codeNotReady   = "not_ready"
	codeNotFound   = "not_found"
)

// maxRequestIDLen ограничивает длину входящего X-Request-Id, как в openapi.yaml.
const maxRequestIDLen = 128

// Router собирает маршруты. Логгер обработчики берут из контекста запроса,
// туда его кладёт BaseContext HTTP-сервера точки входа.
func Router(d Deps) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /health", d.instrument(ports.RouteHealth, d.handleHealth))
	mux.Handle("GET /metrics", d.instrument(ports.RouteMetrics, d.MetricsHandler.ServeHTTP))
	mux.Handle("GET /v1/keys", d.instrument(ports.RouteKeys, d.handleKeys))
	mux.Handle("POST /v1/attrs/batch", d.instrument(ports.RouteBatch, d.handleBatch))
	mux.Handle("GET /v1/articles/{article}/state", d.instrument(ports.RouteState, d.handleState))
	mux.Handle("/", d.instrument(ports.RouteOther, func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, codeNotFound, "no such route: "+r.Method+" "+r.URL.Path, nil)
	}))
	return mux
}

type ctxKey struct{}

// requestID возвращает идентификатор запроса из контекста.
func requestID(ctx context.Context) string {
	v, _ := ctx.Value(ctxKey{}).(string)
	return v
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// instrument ставит X-Request-Id (из запроса или новый) и считает метрики по
// шаблону пути.
func (d Deps) instrument(route string, h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rid := r.Header.Get("X-Request-Id")
		if rid == "" || len(rid) > maxRequestIDLen {
			rid = newRequestID()
		}
		w.Header().Set("X-Request-Id", rid)
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		h(sw, r.WithContext(context.WithValue(r.Context(), ctxKey{}, rid)))
		d.Metrics.ObserveHTTP(route, sw.status, time.Since(start))
	})
}

func newRequestID() string {
	var b [8]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

type errorDetail struct {
	Field string `json:"field"`
	Issue string `json:"issue"`
}

type errorInfo struct {
	Code    string        `json:"code"`
	Message string        `json:"message"`
	Details []errorDetail `json:"details,omitempty"`
}

type errorBody struct {
	Error errorInfo `json:"error"`
}

func writeError(w http.ResponseWriter, status int, code, msg string, details []errorDetail) {
	writeJSON(w, status, errorBody{Error: errorInfo{Code: code, Message: msg, Details: details}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// notReady отвечает 503 not_ready, пока датасет не загружен и дельты не догнаны.
func (d Deps) notReady(w http.ResponseWriter) bool {
	if d.Query.Ready() {
		return false
	}
	writeError(w, http.StatusServiceUnavailable, codeNotReady, "dataset is loading", nil)
	return true
}

func (d Deps) handleHealth(w http.ResponseWriter, _ *http.Request) {
	serving, report := d.Health.Report(time.Now())
	code := http.StatusOK
	if !serving {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, report)
}

func (d Deps) handleKeys(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, catalog.Keys())
}

type cellView struct {
	Status string `json:"status"`
	Value  any    `json:"value"`
}

type stateView struct {
	Article   int64               `json:"article"`
	Version   int64               `json:"version"`
	UpdatedAt string              `json:"updated_at"`
	Source    string              `json:"source"`
	Cells     map[string]cellView `json:"cells"`
}

// handleState отдаёт состояние одного артикула.
func (d Deps) handleState(w http.ResponseWriter, r *http.Request) {
	if d.notReady(w) {
		return
	}
	article, err := strconv.ParseInt(r.PathValue("article"), 10, 64)
	if err != nil || article < event.MinArticle || article > event.MaxArticle {
		validation("article", fmt.Sprintf("must be an integer from %d to %d", event.MinArticle, event.MaxArticle)).write(w)
		return
	}
	row, err := d.Query.State(r.Context(), article)
	if err != nil {
		coreError(w, err)
		return
	}
	if !row.Found {
		writeError(w, http.StatusNotFound, codeNotFound, "article "+strconv.FormatInt(article, 10)+" is not in the dataset", nil)
		return
	}
	out := stateView{
		Article:   article,
		Version:   row.Version,
		UpdatedAt: row.UpdatedAt.UTC().Format(time.RFC3339Nano),
		Source:    string(row.Source),
		Cells:     make(map[string]cellView, catalog.Len()),
	}
	// Ячеек ровно по ключу каталога: это проверяет адаптер ядра (ports.CoreReader).
	for i, k := range catalog.Keys() {
		c := row.Cells[i]
		cv := cellView{Status: c.Status.String()}
		if c.Status == catalog.Present {
			switch k.Type {
			case catalog.TypeInt:
				cv.Value = c.Int
			case catalog.TypeFloat:
				cv.Value = c.Float
			default:
				cv.Value = c.Str
			}
		}
		out.Cells[k.Name] = cv
	}
	writeJSON(w, http.StatusOK, out)
}
