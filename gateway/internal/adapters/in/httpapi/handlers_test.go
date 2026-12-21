package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/card-attrs/gateway/internal/adapters/out/coregrpc"
	"example.com/card-attrs/gateway/internal/adapters/out/metrics"
	"example.com/card-attrs/gateway/internal/app/bootstrap"
	"example.com/card-attrs/gateway/internal/app/health"
	"example.com/card-attrs/gateway/internal/app/query"
	"example.com/card-attrs/gateway/internal/coretest"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/gateway/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

type api struct {
	t      *testing.T
	h      http.Handler
	srv    *coretest.Core
	core   *coregrpc.Client
	m      *metrics.Registry
	health *health.State
	logs   *coretest.Logs
	norm   *normalize.Normalizer
}

// newAPI поднимает HTTP-слой на датасете проверки: 1000 карточек из бутстрапа.
func newAPI(t *testing.T, specsFirst string, batchMax int) *api {
	t.Helper()
	norm := normalize.New([]string{specsFirst})
	srv := coretest.Start(t, t.TempDir())
	core := srv.Client
	if _, err := core.Init(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Bootstrap(t.Context(), func(send func(*catalog.Row) error) error {
		_, err := bootstrap.Read(ports.WithLogger(t.Context(), slog.New(slog.DiscardHandler)), bytes.NewReader(dataset.Bootstrap()), norm, send)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	a := &api{t: t, srv: srv, core: core, m: metrics.New("card-events", core.Stats), health: health.New(true), logs: &coretest.Logs{}, norm: norm}
	a.health.SetReady()
	a.h = a.router(batchMax)
	return a
}

// router собирает HTTP-слой так же, как точка входа.
func (a *api) router(batchMax int) http.Handler {
	return withLogger(Router(Deps{Query: query.New(a.core, a.health, nil), Health: a.health, Metrics: a.m, MetricsHandler: a.m.Handler(), BatchMax: batchMax}), a.logs)
}

// withLogger кладёт логгер в контекст запроса вместо BaseContext HTTP-сервера
// точки входа: тесты вызывают обработчик без сервера.
func withLogger(h http.Handler, logs *coretest.Logs) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(rw, r.WithContext(logs.Ctx(r.Context())))
	})
}

// apply передаёт строки ядру, как это делает консьюмер.
func (a *api) apply(rows ...*catalog.Row) {
	a.t.Helper()
	if _, err := a.core.Apply(a.t.Context(), rows, nil); err != nil {
		a.t.Fatal(err)
	}
}

func (a *api) do(method, path, body string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	a.h.ServeHTTP(rec, req)
	return rec
}

// decoded раскодирует ответ батча так же, как клиент.
type decoded struct {
	Articles []int64                   `json:"articles"`
	NotFound []int                     `json:"not_found"`
	Cols     map[string]map[string]any `json:"cols"`
	raw      []byte
}

type cell struct {
	status string
	value  any
}

func (a *api) batch(articles []int64, keys ...string) decoded {
	a.t.Helper()
	req := map[string]any{"articles": articles}
	if keys != nil {
		req["keys"] = keys
	}
	body, _ := json.Marshal(req)
	rec := a.do(http.MethodPost, "/v1/attrs/batch", string(body))
	if rec.Code != http.StatusOK {
		a.t.Fatalf("батч: код %d, тело %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		a.t.Errorf("Content-Type %q", ct)
	}
	if rec.Header().Get("Content-Encoding") != "" {
		a.t.Error("ответ не должен быть сжат без Accept-Encoding")
	}
	d := decoded{raw: rec.Body.Bytes()}
	if err := json.Unmarshal(d.raw, &d); err != nil {
		a.t.Fatalf("ответ не JSON: %s", d.raw)
	}
	return d
}

func ints(v any) []int {
	list := v.([]any)
	out := make([]int, len(list))
	for i, x := range list {
		out[i] = int(x.(float64))
	}
	return out
}

// decode раскодирует ячейку позиции p колонки key и проверяет инварианты формы.
func (d decoded) decode(t *testing.T, key string, p int) cell {
	t.Helper()
	col := d.Cols[key]
	if col == nil {
		t.Fatalf("колонки %s нет в ответе", key)
	}
	missing := false
	for _, nf := range d.NotFound {
		missing = missing || nf == p
	}
	has := func(list []int) bool {
		return slices.Contains(list, p)
	}
	switch col["enc"] {
	case "dict":
		idx, dict := ints(col["idx"]), col["dict"].([]any)
		if len(idx) != len(d.Articles) {
			t.Fatalf("%s: длина idx %d", key, len(idx))
		}
		switch {
		case idx[p] >= 0 && idx[p] < len(dict):
			return cell{"present", dict[idx[p]]}
		case idx[p] == -2:
			return cell{"unparsed", nil}
		case idx[p] == -1 && missing:
			return cell{"not_found", nil}
		case idx[p] == -1:
			return cell{"absent", nil}
		}
		t.Fatalf("%s: idx[%d] = %d вне словаря", key, p, idx[p])
	case "num":
		val, unparsed := col["val"].([]any), ints(col["unparsed"])
		if len(val) != len(d.Articles) {
			t.Fatalf("%s: длина val %d", key, len(val))
		}
		switch {
		case val[p] != nil:
			return cell{"present", val[p]}
		case has(unparsed):
			return cell{"unparsed", nil}
		case missing:
			return cell{"not_found", nil}
		}
		return cell{"absent", nil}
	case "sparse":
		pres, values, unparsed := ints(col["present"]), col["value"].([]any), ints(col["unparsed"])
		if len(pres) != len(values) {
			t.Fatalf("%s: длина value %d не равна длине present %d", key, len(values), len(pres))
		}
		for i, pos := range pres {
			if pos == p {
				return cell{"present", values[i]}
			}
		}
		switch {
		case has(unparsed):
			return cell{"unparsed", nil}
		case missing:
			return cell{"not_found", nil}
		}
		return cell{"absent", nil}
	}
	t.Fatalf("%s: неизвестная кодировка %v", key, col["enc"])
	return cell{}
}

// column раскодирует колонку целиком: значение для PRESENT, строка статуса для остальных.
func (d decoded) column(t *testing.T, key string) []any {
	t.Helper()
	out := make([]any, len(d.Articles))
	for p := range d.Articles {
		c := d.decode(t, key, p)
		if c.status == "present" {
			out[p] = c.value
		} else {
			out[p] = c.status
		}
	}
	return out
}

func (a *api) cells() map[string]float64 {
	out := map[string]float64{}
	for _, s := range []string{"present", "absent", "unparsed", "not_found"} {
		out[s], _ = a.m.Value("batch_cells_total", "status", s)
	}
	return out
}

func (a *api) expectCells(before map[string]float64, present, absent, unparsed, notFound float64) {
	a.t.Helper()
	after := a.cells()
	got := []float64{after["present"] - before["present"], after["absent"] - before["absent"], after["unparsed"] - before["unparsed"], after["not_found"] - before["not_found"]}
	want := []float64{present, absent, unparsed, notFound}
	if !reflect.DeepEqual(got, want) {
		a.t.Errorf("прирост batch_cells_total present/absent/unparsed/not_found %v, ожидалось %v", got, want)
	}
}

func (a *api) requests(route, status string) float64 {
	v, _ := a.m.Value("http_requests_total", "route", route, "status", status)
	return v
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	g, _ := json.Marshal(got)
	w, _ := json.Marshal(want)
	if string(g) != string(w) {
		t.Errorf("%s: %s, ожидалось %s", what, g, w)
	}
}

func seq(from, n int64) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = from + int64(i)
	}
	return out
}

var scenario4 = []int64{30000105, 30000101, 30000110, 30000103, 30000102, 30000109, 30000104, 30000108, 30000107, 30000106}

// Сценарий 2 контракта.
func TestKeysCatalog(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	rec := a.do(http.MethodGet, "/v1/keys", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("код %d", rec.Code)
	}
	var keys []map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &keys); err != nil {
		t.Fatal(err)
	}
	want := map[string][3]string{
		"country":          {"string", "dict", "Страна-изготовитель"},
		"items_in_pack":    {"int", "num", "Штук в упаковке"},
		"weight_kg":        {"float", "num", "Масса с упаковкой"},
		"certificate_code": {"string", "sparse", "Номер сертификата"},
	}
	if len(keys) != 4 {
		t.Fatalf("ключей %d", len(keys))
	}
	for _, k := range keys {
		w, ok := want[k["key"]]
		if !ok || k["type"] != w[0] || k["encoding"] != w[1] || k["source"] != w[2] || k["description"] == "" {
			t.Errorf("ключ %v", k)
		}
	}
}

// Сценарий 3 контракта: 12 запросов, каждый нарушает ровно одно правило.
func TestBatchValidation(t *testing.T) {
	for _, batchMax := range []int{1000, 200} {
		t.Run(fmt.Sprint("batch_max=", batchMax), func(t *testing.T) {
			a := newAPI(t, "weight_kg", batchMax)
			list := func(v []int64) string { b, _ := json.Marshal(v); return string(b) }
			keys21 := make([]string, 21)
			for i := range keys21 {
				keys21[i] = fmt.Sprintf("k%d", i)
			}
			k21, _ := json.Marshal(keys21)
			cases := []struct {
				name string
				body string
				code string
			}{
				{"1 обрезанный JSON", `{"articles": [30000101,`, "validation_error"},
				{"2 пустой articles", `{"articles": []}`, "empty_batch"},
				{"3 нет articles", `{"keys": ["country"]}`, "empty_batch"},
				{"4 больше batch_max", `{"articles": ` + list(seq(30000001, int64(batchMax)+1)) + `}`, "too_large"},
				{"5 повтор артикула", `{"articles": [30000101, 30000102, 30000101]}`, "validation_error"},
				{"6 артикул строкой", `{"articles": ["30000101"]}`, "validation_error"},
				{"7 дробный артикул", `{"articles": [30000101.5]}`, "validation_error"},
				{"8 артикул вне диапазона", `{"articles": [0]}`, "validation_error"},
				{"9 неизвестный ключ", `{"articles": [30000101], "keys": ["country", "color"]}`, "validation_error"},
				{"10 больше 20 ключей", `{"articles": [30000101], "keys": ` + string(k21) + `}`, "validation_error"},
				{"11 повтор ключа", `{"articles": [30000101], "keys": ["country", "country"]}`, "validation_error"},
			}
			before := a.cells()
			for _, c := range cases {
				rec := a.do(http.MethodPost, "/v1/attrs/batch", c.body)
				var e errorBody
				if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
					t.Fatalf("%s: тело не JSON: %s", c.name, rec.Body.String())
				}
				if rec.Code != http.StatusBadRequest || e.Error.Code != c.code || e.Error.Message == "" {
					t.Errorf("%s: код %d, ошибка %+v, ожидалось 400 %s", c.name, rec.Code, e.Error, c.code)
				}
				if c.code == "validation_error" && (len(e.Error.Details) == 0 || e.Error.Details[0].Field == "" || e.Error.Details[0].Issue == "") {
					t.Errorf("%s: validation_error без details: %+v", c.name, e.Error)
				}
				if rec.Header().Get("X-Request-Id") == "" || rec.Header().Get("Content-Type") != "application/json" {
					t.Errorf("%s: заголовки ответа %v", c.name, rec.Header())
				}
			}
			a.expectCells(before, 0, 0, 0, 0)
			if got, _ := a.m.Value("batch_articles_count"); got != 0 {
				t.Errorf("batch_articles_count %v после невалидных запросов", got)
			}

			d := a.batch(seq(30000001, int64(batchMax))) // (12) ровно batch_max
			if len(d.Articles) != batchMax || len(d.Cols["country"]["idx"].([]any)) != batchMax || len(d.Cols["weight_kg"]["val"].([]any)) != batchMax {
				t.Errorf("длины articles, idx и val должны быть равны batch_max")
			}
			if a.requests(ports.RouteBatch, "400") != 11 || a.requests(ports.RouteBatch, "200") != 1 {
				t.Errorf("http_requests_total: 400=%v, 200=%v", a.requests(ports.RouteBatch, "400"), a.requests(ports.RouteBatch, "200"))
			}
			if got, _ := a.m.Value("http_request_duration_seconds_count", "route", ports.RouteBatch); got != 12 {
				t.Errorf("http_request_duration_seconds_count %v, ожидалось 12", got)
			}
		})
	}
}

func TestBatchValidationOtherShapes(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	cases := map[string]string{
		`{"articles": 5}`:                                      "validation_error",
		`{"articles": null}`:                                   "empty_batch",
		`{"articles": [true]}`:                                 "validation_error",
		`{"articles": [1e400]}`:                                "validation_error",
		`{"articles": [1000000000]}`:                           "validation_error",
		`{"articles": [30000101], "keys": "country"}`:          "validation_error",
		`{"articles": [30000101], "keys": [7]}`:                "validation_error",
		`{"articles": [30000101]} {"articles": [1]}`:           "validation_error",
		`[30000101]`:                                           "validation_error",
		`{"articles": [` + strings.Repeat("1,", 1<<20) + `1]}`: "validation_error",
	}
	for body, code := range cases {
		rec := a.do(http.MethodPost, "/v1/attrs/batch", body)
		var e errorBody
		if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
			t.Errorf("%.60s: тело ответа не JSON: %v: %s", body, err, rec.Body.String())
		}
		if rec.Code != http.StatusBadRequest || e.Error.Code != code {
			t.Errorf("%.60s: код %d %s, ожидалось 400 %s", body, rec.Code, e.Error.Code, code)
		}
	}
	// Целое в экспоненциальной записи и keys: null допустимы.
	rec := a.do(http.MethodPost, "/v1/attrs/batch", `{"articles": [3.0000101e7], "keys": null, "extra": 1}`)
	if rec.Code != http.StatusOK {
		t.Errorf("код %d: %s", rec.Code, rec.Body.String())
	}
}

// Сценарий 4 контракта. Разбор держится семантики encoding/json v1: повтор
// поля берёт последнее значение, невалидный UTF-8 становится U+FFFD и доходит
// до проверки ключа. encoding/json/v2 отвергает оба тела, поэтому разбор на
// v2 не переведён.
func TestParseBatchKeepsJSONv1Semantics(t *testing.T) {
	req, rerr := parseBatch([]byte(`{"articles": [1], "articles": [30000101, 30000102]}`), 1000)
	if rerr != nil || !slices.Equal(req.articles, []int64{30000101, 30000102}) {
		t.Errorf("повтор articles: %+v, %+v", req, rerr)
	}
	_, rerr = parseBatch([]byte("{\"articles\": [30000101], \"keys\": [\"\xff\"]}"), 1000)
	if rerr == nil || rerr.code != codeValidation || len(rerr.details) == 0 || rerr.details[0].Field != "keys[0]" || rerr.details[0].Issue != "unknown key \uFFFD" {
		t.Errorf("невалидный UTF-8 в ключе: %+v", rerr)
	}
}

func TestBatchOK(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	before := a.cells()
	d := a.batch(scenario4)

	equal(t, "articles", d.Articles, scenario4)
	if len(d.NotFound) != 0 || len(d.Cols) != 4 {
		t.Errorf("not_found %v, колонок %d", d.NotFound, len(d.Cols))
	}
	for key, enc := range map[string]string{"country": "dict", "items_in_pack": "num", "weight_kg": "num", "certificate_code": "sparse"} {
		if d.Cols[key]["enc"] != enc {
			t.Errorf("кодировка %s: %v", key, d.Cols[key]["enc"])
		}
	}
	equal(t, "country", d.column(t, "country"), []string{"Китай", "Россия", "Китай", "Узбекистан", "Беларусь", "Турция", "Турция", "Узбекистан", "Беларусь", "Россия"})
	equal(t, "items_in_pack", d.column(t, "items_in_pack"), []int{4, 6, 3, 2, 1, 2, 3, 1, 6, 5})
	equal(t, "weight_kg", d.column(t, "weight_kg"), []float64{6.5, 5.5, 7.75, 6, 5.75, 7.5, 6.25, 7.25, 7, 6.75})
	equal(t, "certificate_code.present", d.Cols["certificate_code"]["present"], []int{0, 2})
	equal(t, "certificate_code.value", d.Cols["certificate_code"]["value"], []string{"RU-D-CN-30000105", "RU-D-CN-30000110"})

	// Ответ побайтно совпадает с примером three_encodings из openapi.yaml.
	want := `{"articles":[30000105,30000101,30000110,30000103,30000102,30000109,30000104,30000108,30000107,30000106],"not_found":[],"cols":{` +
		`"country":{"enc":"dict","dict":["Китай","Россия","Узбекистан","Беларусь","Турция"],"idx":[0,1,0,2,3,4,4,2,3,1]},` +
		`"items_in_pack":{"enc":"num","val":[4,6,3,2,1,2,3,1,6,5],"unparsed":[]},` +
		`"weight_kg":{"enc":"num","val":[6.5,5.5,7.75,6,5.75,7.5,6.25,7.25,7,6.75],"unparsed":[]},` +
		`"certificate_code":{"enc":"sparse","present":[0,2],"value":["RU-D-CN-30000105","RU-D-CN-30000110"],"unparsed":[]}}}`
	if string(d.raw) != want {
		t.Errorf("тело ответа:\n%s\nожидалось:\n%s", d.raw, want)
	}

	a.expectCells(before, 32, 8, 0, 0)
	if c, _ := a.m.Value("batch_articles_count"); c != 1 {
		t.Errorf("batch_articles_count %v", c)
	}
	if s, _ := a.m.Value("batch_articles_sum"); s != 10 {
		t.Errorf("batch_articles_sum %v", s)
	}
	if s, _ := a.m.Value("batch_response_bytes_sum"); s != float64(len(d.raw)) {
		t.Errorf("batch_response_bytes_sum %v, длина тела %d", s, len(d.raw))
	}
}

// Сценарий 5 контракта.
func TestNotFound(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	before := a.cells()
	d := a.batch([]int64{30000101, 39000001, 30000102, 39000002, 30000103})
	equal(t, "not_found", d.NotFound, []int{1, 3})
	equal(t, "country", d.column(t, "country"), []string{"Россия", "not_found", "Беларусь", "not_found", "Узбекистан"})
	equal(t, "idx", d.Cols["country"]["idx"], []int{0, -1, 1, -1, 2})
	equal(t, "val", d.Cols["items_in_pack"]["val"], []any{6, nil, 1, nil, 2})
	equal(t, "weight", d.Cols["weight_kg"]["val"], []any{5.5, nil, 5.75, nil, 6})
	equal(t, "unparsed", d.Cols["items_in_pack"]["unparsed"], []int{})
	equal(t, "present", d.Cols["certificate_code"]["present"], []int{})

	d = a.batch([]int64{39000001})
	equal(t, "not_found", d.NotFound, []int{0})
	a.expectCells(before, 9, 3, 0, 12)
}

// Сценарий 6 контракта: статусы ячеек в батче и в состоянии артикула.
func TestCellStatus(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	before := a.cells()
	d := a.batch([]int64{30000001, 30000002, 30000003, 30000004})
	equal(t, "country", d.column(t, "country"), []string{"Китай", "", "absent", "unparsed"})
	equal(t, "idx", d.Cols["country"]["idx"], []int{0, 1, -1, -2})
	equal(t, "items val", d.Cols["items_in_pack"]["val"], []any{0, 1, nil, nil})
	equal(t, "items unparsed", d.Cols["items_in_pack"]["unparsed"], []int{3})
	equal(t, "weight val", d.Cols["weight_kg"]["val"], []any{0, 0.5, nil, nil})
	equal(t, "weight unparsed", d.Cols["weight_kg"]["unparsed"], []int{3})
	equal(t, "cert present", d.Cols["certificate_code"]["present"], []int{1})
	equal(t, "cert value", d.Cols["certificate_code"]["value"], []string{""})
	equal(t, "cert unparsed", d.Cols["certificate_code"]["unparsed"], []int{3})
	a.expectCells(before, 7, 5, 4, 0)

	rec := a.do(http.MethodGet, "/v1/articles/30000001/state", "")
	want := `{"article":30000001,"version":1,"updated_at":"2026-01-01T00:00:00Z","source":"base","cells":{` +
		`"certificate_code":{"status":"absent","value":null},"country":{"status":"present","value":"Китай"},` +
		`"items_in_pack":{"status":"present","value":0},"weight_kg":{"status":"present","value":0}}}`
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != want {
		t.Errorf("состояние 30000001: %d %s", rec.Code, rec.Body.String())
	}
	for article, status := range map[int]string{30000003: "absent", 30000004: "unparsed"} {
		st := a.state(int64(article))
		for _, k := range catalog.Keys() {
			c := st.Cells[k.Name]
			if c.Status != status || c.Value != nil {
				t.Errorf("%d, %s: %+v, ожидалось %s и null", article, k.Name, c, status)
			}
		}
	}
	st := a.state(30000002)
	if st.Cells["country"] != (cellView{"present", ""}) || st.Cells["certificate_code"] != (cellView{"present", ""}) || st.Cells["weight_kg"] != (cellView{"present", 0.5}) {
		t.Errorf("30000002: %+v", st.Cells)
	}
}

func (a *api) state(article int64) stateView {
	a.t.Helper()
	rec := a.do(http.MethodGet, fmt.Sprintf("/v1/articles/%d/state", article), "")
	if rec.Code != http.StatusOK {
		a.t.Fatalf("состояние %d: код %d", article, rec.Code)
	}
	var st stateView
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		a.t.Fatal(err)
	}
	return st
}

// Сценарий 7 контракта.
func TestNormalizeUnits(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	d := a.batch([]int64{30000005, 30000006, 30000007, 30000008}, "items_in_pack", "weight_kg")
	if len(d.Cols) != 2 {
		t.Errorf("колонок %d", len(d.Cols))
	}
	equal(t, "items val", d.Cols["items_in_pack"]["val"], []any{6, 12, 3, nil})
	equal(t, "items unparsed", d.Cols["items_in_pack"]["unparsed"], []int{3})
	equal(t, "weight val", d.Cols["weight_kg"]["val"], []any{18.4, 18.4, 2.5, nil})
	equal(t, "weight unparsed", d.Cols["weight_kg"]["unparsed"], []int{3})
}

// Сценарий 8 контракта для обоих вариантов переопределения.
func TestResolveConflict(t *testing.T) {
	articles := []int64{30000009, 30000010, 30000011, 30000012}
	t.Run("переопределение у weight_kg", func(t *testing.T) {
		d := newAPI(t, "weight_kg", 1000).batch(articles)
		equal(t, "country", d.column(t, "country"), []string{"Китай", "Турция", "Китай", "Беларусь"})
		equal(t, "items val", d.Cols["items_in_pack"]["val"], []any{4, 5, nil, 2})
		equal(t, "items unparsed", d.Cols["items_in_pack"]["unparsed"], []int{2})
		equal(t, "weight val", d.Cols["weight_kg"]["val"], []any{1.5, 3, nil, 1})
		equal(t, "weight unparsed", d.Cols["weight_kg"]["unparsed"], []int{2})
		equal(t, "cert present", d.Cols["certificate_code"]["present"], []int{0, 1})
		equal(t, "cert value", d.Cols["certificate_code"]["value"], []string{"B-2", "C-3"})
	})
	t.Run("переопределение у items_in_pack", func(t *testing.T) {
		d := newAPI(t, "items_in_pack", 1000).batch(articles)
		equal(t, "country", d.column(t, "country"), []string{"Китай", "Турция", "Китай", "Беларусь"})
		equal(t, "items val", d.Cols["items_in_pack"]["val"], []any{2, 5, 3, 2})
		equal(t, "items unparsed", d.Cols["items_in_pack"]["unparsed"], []int{})
		equal(t, "weight val", d.Cols["weight_kg"]["val"], []any{2.5, 3, 2, 1})
		equal(t, "weight unparsed", d.Cols["weight_kg"]["unparsed"], []int{})
		equal(t, "cert value", d.Cols["certificate_code"]["value"], []string{"B-2", "C-3"})
	})
}

// Сценарий 9 контракта: инварианты формы и совпадение батча с состоянием артикула.
func TestEncodingsMatchState(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	articles := append(seq(30000101, 15), 30000001, 30000003, 30000004, 39000001, 30000002)
	d := a.batch(articles)
	equal(t, "not_found", d.NotFound, []int{18})

	idx, dict := ints(d.Cols["country"]["idx"]), d.Cols["country"]["dict"].([]any)
	used := map[int]bool{}
	for _, i := range idx {
		if i < -2 || i >= len(dict) {
			t.Errorf("idx %d вне диапазона", i)
		}
		used[i] = true
	}
	seen := map[any]bool{}
	for i, v := range dict {
		if seen[v] || !used[i] {
			t.Errorf("значение словаря %q повторяется или без ссылки", v)
		}
		seen[v] = true
	}
	pres, unp := ints(d.Cols["certificate_code"]["present"]), ints(d.Cols["certificate_code"]["unparsed"])
	for _, list := range [][]int{pres, unp, ints(d.Cols["items_in_pack"]["unparsed"])} {
		for i := 1; i < len(list); i++ {
			if list[i] <= list[i-1] {
				t.Errorf("список позиций не возрастает: %v", list)
			}
		}
	}
	for _, p := range pres {
		for _, u := range unp {
			if p == u {
				t.Errorf("позиция %d и в present, и в unparsed", p)
			}
		}
	}
	for _, key := range []string{"country", "items_in_pack", "weight_kg", "certificate_code"} {
		if c := d.decode(t, key, 18); c.status != "not_found" {
			t.Errorf("филлер на позиции 18, колонка %s: %+v", key, c)
		}
	}

	for p, article := range articles {
		if article == 39000001 {
			if rec := a.do(http.MethodGet, "/v1/articles/39000001/state", ""); rec.Code != http.StatusNotFound {
				t.Errorf("состояние несуществующего артикула: код %d", rec.Code)
			}
			continue
		}
		st := a.state(article)
		for _, k := range catalog.Keys() {
			got, want := d.decode(t, k.Name, p), st.Cells[k.Name]
			if got.status != want.Status || !reflect.DeepEqual(got.value, want.Value) {
				t.Errorf("артикул %d, %s: в батче %+v, в состоянии %+v", article, k.Name, got, want)
			}
		}
	}
}

// Сценарий 10 контракта.
func TestKeysSubset(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	before := a.cells()
	d := a.batch(scenario4, "weight_kg", "country")
	if len(d.Cols) != 2 || d.Cols["weight_kg"] == nil || d.Cols["country"] == nil {
		t.Errorf("в cols должны быть ровно запрошенные ключи: %v", d.Cols)
	}
	if !bytes.Contains(d.raw, []byte(`"cols":{"weight_kg":`)) {
		t.Errorf("колонки идут в порядке запроса: %s", d.raw)
	}
	equal(t, "weight_kg", d.column(t, "weight_kg"), []float64{6.5, 5.5, 7.75, 6, 5.75, 7.5, 6.25, 7.25, 7, 6.75})
	d = a.batch(scenario4, []string{}...)
	if len(d.Cols) != 4 {
		t.Errorf("пустой keys означает все ключи, колонок %d", len(d.Cols))
	}
	rec := a.do(http.MethodPost, "/v1/attrs/batch", `{"articles":[30000105],"keys":[]}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "certificate_code") {
		t.Errorf("keys: []: %d %s", rec.Code, rec.Body.String())
	}
	a.expectCells(before, 20+32+4, 8, 0, 0)
}

// Сценарий 11 контракта: состав /metrics.
func TestMetricsEndpoint(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	a.batch(scenario4)
	a.state(30000101)
	a.do(http.MethodGet, "/v1/articles/39000001/state", "")
	a.do(http.MethodGet, "/metrics", "")
	rec := a.do(http.MethodGet, "/metrics", "")
	text := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("код %d, Content-Type %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	for _, line := range []string{
		`http_requests_total{route="/v1/attrs/batch",status="200"} 1`,
		`http_requests_total{route="/v1/attrs/batch",status="400"} 0`,
		`http_requests_total{route="/v1/articles/{article}/state",status="200"} 1`,
		`http_requests_total{route="/v1/articles/{article}/state",status="404"} 1`,
		`http_requests_total{route="/metrics",status="200"} 1`,
		`http_request_duration_seconds_bucket{route="/v1/attrs/batch",le="+Inf"} 1`,
		`http_request_duration_seconds_count{route="/v1/keys"} 0`,
		`batch_articles_sum 10`, `batch_articles_count 1`, `batch_articles_bucket{le="10"} 1`,
		`batch_cells_total{status="present"} 32`, `batch_cells_total{status="not_found"} 0`,
		`batch_response_bytes_count 1`,
		`normalize_cells_total{key="country",status="present"}`,
		`consumer_events_total{result="applied",topic="card-events"} 0`,
		`consumer_dlq_total{reason="unknown_schema_version",topic="card-events"} 0`,
		`consumer_retries_total{topic="card-events"} 0`,
		`snapshot_load_total{result="missing"} 0`, `snapshot_version 0`, `snapshot_age_seconds 0`,
		`snapshot_duration_seconds_count 0`, `view_swaps_total`, `overlay_rows`, `dataset_rows`, `dataset_bytes_per_row`,
	} {
		if !strings.Contains(text, line) {
			t.Errorf("в /metrics нет %q", line)
		}
	}
	if strings.Contains(text, "30000101") || strings.Contains(text, "39000001") {
		t.Error("конкретный артикул попал в label route")
	}
}

// Сценарий 12 контракта.
func TestRequestID(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	rec := a.do(http.MethodPost, "/v1/attrs/batch", `{"articles":[30000101]}`, "X-Request-Id", "check-123")
	if got := rec.Header().Get("X-Request-Id"); got != "check-123" {
		t.Errorf("X-Request-Id %q", got)
	}
	rec = a.do(http.MethodPost, "/v1/attrs/batch", `{"articles":[30000101]}`)
	generated := rec.Header().Get("X-Request-Id")
	if generated == "" || generated == "check-123" {
		t.Errorf("сгенерированный X-Request-Id %q", generated)
	}
	rec = a.do(http.MethodGet, "/v1/keys", "", "X-Request-Id", strings.Repeat("x", 200))
	if got := rec.Header().Get("X-Request-Id"); got == "" || len(got) > 128 {
		t.Errorf("слишком длинный X-Request-Id должен заменяться своим: %q", got)
	}

	var found map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(a.logs.String()), "\n") {
		var recd map[string]any
		if err := json.Unmarshal([]byte(line), &recd); err != nil {
			t.Fatalf("строка лога не JSON: %q", line)
		}
		if recd["event"] == "batch" && recd["request_id"] == "check-123" {
			found = recd
		}
	}
	if found == nil {
		t.Fatalf("в логе нет записи batch с request_id check-123:\n%s", a.logs.String())
	}
	for _, field := range []string{"ts", "level", "msg", "articles", "keys", "not_found", "status", "bytes", "duration_ms"} {
		if _, ok := found[field]; !ok {
			t.Errorf("в записи batch нет поля %s: %v", field, found)
		}
	}
	if found["articles"] != 1.0 || found["keys"] != 4.0 || found["not_found"] != 0.0 || found["status"] != 200.0 || found["bytes"].(float64) <= 0 {
		t.Errorf("запись batch: %v", found)
	}
	a.do(http.MethodPost, "/v1/attrs/batch", `{"articles":[]}`, "X-Request-Id", "bad-1")
	if !strings.Contains(a.logs.String(), `"request_id":"bad-1","articles":0,"keys":0,"not_found":0,"status":400`) {
		t.Errorf("отклонённый батч тоже пишется в лог:\n%s", a.logs.String())
	}
}

// Сценарий 19 контракта: ответ на 100 артикулов не больше 4 КБ без сжатия.
func TestResponseSize(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	articles := seq(30000101, 100)
	d := a.batch(articles)
	if len(d.raw) > 4096 {
		t.Errorf("тело ответа %d байт, цель не больше 4096", len(d.raw))
	}
	t.Logf("ответ на 100 артикулов: %d байт", len(d.raw))
	for p, article := range articles {
		cert, hasCert := dataset.CertOf(article)
		want := map[string]cell{
			"country":          {"present", dataset.CountryOf(article)},
			"items_in_pack":    {"present", float64(dataset.ItemsOf(article))},
			"weight_kg":        {"present", dataset.WeightOf(article)},
			"certificate_code": {"absent", nil},
		}
		if hasCert {
			want["certificate_code"] = cell{"present", cert}
		}
		for key, w := range want {
			if got := d.decode(t, key, p); got != w {
				t.Errorf("артикул %d, %s: %+v, ожидалось %+v", article, key, got, w)
			}
		}
	}
	if s, _ := a.m.Value("batch_response_bytes_sum"); s != float64(len(d.raw)) {
		t.Errorf("batch_response_bytes_sum %v, длина тела %d", s, len(d.raw))
	}
}

func TestNotReadyAndHealth(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	a.health = health.New(true)
	a.h = a.router(1000)

	rec := a.do(http.MethodGet, "/health", "")
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"status":"loading"`) {
		t.Errorf("health до готовности: %d %s", rec.Code, rec.Body.String())
	}
	for _, req := range [][2]string{{http.MethodPost, "/v1/attrs/batch"}, {http.MethodGet, "/v1/articles/30000101/state"}} {
		rec = a.do(req[0], req[1], `{"articles":[30000101]}`)
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"code":"not_ready"`) {
			t.Errorf("%s %s до готовности: %d %s", req[0], req[1], rec.Code, rec.Body.String())
		}
	}
	if rec = a.do(http.MethodGet, "/v1/keys", ""); rec.Code != http.StatusOK {
		t.Errorf("каталог ключей не зависит от готовности: %d", rec.Code)
	}

	a.health.SetReady()
	a.health.SetSnapshot(3, time.Now())
	rec = a.do(http.MethodGet, "/health", "")
	var rep health.Report
	if err := json.Unmarshal(rec.Body.Bytes(), &rep); err != nil {
		t.Fatalf("health после готовности: тело не JSON: %v: %s", err, rec.Body.String())
	}
	if rec.Code != http.StatusOK || rep.Status != "ok" || rep.Kafka != "up" || rep.Snapshot.Version != 3 || rep.Snapshot.AgeSeconds == nil {
		t.Errorf("health после готовности: %d %s", rec.Code, rec.Body.String())
	}
	a.health.SetKafka(false)
	rec = a.do(http.MethodGet, "/health", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"degraded"`) || !strings.Contains(rec.Body.String(), `"kafka":"down"`) {
		t.Errorf("health без брокера: %d %s", rec.Code, rec.Body.String())
	}
	if rec = a.do(http.MethodPost, "/v1/attrs/batch", `{"articles":[30000101]}`); rec.Code != http.StatusOK {
		t.Errorf("батч без брокера обслуживается из памяти: %d", rec.Code)
	}
}

// Ядро отказало после готовности: чтение отвечает 503, /health 200 degraded,
// в логе core_unavailable. Ядро вернулось: снова ok.
func TestCoreFailsAfterReady(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	a.core.OnState(a.health.SetCore)
	a.srv.Stop()
	for _, req := range [][2]string{{http.MethodPost, "/v1/attrs/batch"}, {http.MethodGet, "/v1/articles/30000101/state"}} {
		rec := a.do(req[0], req[1], `{"articles":[30000101]}`)
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"code":"not_ready","message":"core is unavailable"`) {
			t.Errorf("%s %s при отказе ядра: %d %s", req[0], req[1], rec.Code, rec.Body.String())
		}
	}
	rec := a.do(http.MethodGet, "/health", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"degraded"`) || !strings.Contains(rec.Body.String(), `"kafka":"up"`) {
		t.Errorf("health при отказе ядра: %d %s", rec.Code, rec.Body.String())
	}
	if got := strings.Count(a.logs.String(), `"msg":"core call failed","event":"core_unavailable"`); got != 2 {
		t.Errorf("записей core_unavailable %d, ожидалось 2:\n%s", got, a.logs.String())
	}
	if !strings.Contains(a.logs.String(), `"event":"batch","request_id":`) || !strings.Contains(a.logs.String(), `"status":503`) {
		t.Errorf("запись batch без статуса 503:\n%s", a.logs.String())
	}
}

// Отключение клиента не отказ ядра: core_unavailable нет, health не меняется.
func TestClientCancelIsNotCoreFailure(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	a.core.OnState(a.health.SetCore)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, req := range []*http.Request{
		httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/attrs/batch", strings.NewReader(`{"articles":[30000101]}`)),
		httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/articles/30000101/state", nil),
	} {
		a.h.ServeHTTP(httptest.NewRecorder(), req)
	}
	if strings.Contains(a.logs.String(), "core_unavailable") {
		t.Errorf("отключение клиента записано как отказ ядра:\n%s", a.logs.String())
	}
	if rec := a.do(http.MethodGet, "/health", ""); !strings.Contains(rec.Body.String(), `"status":"ok"`) {
		t.Errorf("отключение клиента изменило health: %s", rec.Body.String())
	}
}

// protocolReader отвечает не по протоколу.
type protocolReader struct{}

func (protocolReader) Lookup(context.Context, []int64, []int) (ports.LookupResult, error) {
	return ports.LookupResult{}, ports.ProtocolError("Lookup: key country: dict: 1 idx for 2 articles")
}

func (protocolReader) State(context.Context, int64) (ports.StateResult, error) {
	return ports.StateResult{}, ports.ProtocolError("State: 3 cells for 4 keys")
}

// Ответ ядра не по протоколу даёт 503 и core_unavailable, а не ответ с
// подставленными значениями.
func TestProtocolViolationIsCoreFailure(t *testing.T) {
	logs := &coretest.Logs{}
	st := health.New(true)
	st.SetReady()
	m := metrics.New("card-events", nil)
	h := withLogger(Router(Deps{Query: query.New(protocolReader{}, st, nil), Health: st, Metrics: m, MetricsHandler: m.Handler(), BatchMax: 1000}), logs)
	for _, req := range [][2]string{{http.MethodPost, "/v1/attrs/batch"}, {http.MethodGet, "/v1/articles/30000101/state"}} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), req[0], req[1], strings.NewReader(`{"articles":[30000101,30000102]}`)))
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"code":"not_ready","message":"core returned an invalid response"`) {
			t.Errorf("%s %s: %d %s", req[0], req[1], rec.Code, rec.Body.String())
		}
	}
	for _, want := range []string{`"msg":"core returned an invalid response","event":"core_unavailable","err":"core response violates the protocol: Lookup`, `"err":"core response violates the protocol: State: 3 cells for 4 keys"`} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("в логе нет %s:\n%s", want, logs.String())
		}
	}
}

func TestStateErrorsAndUnknownRoute(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	for _, path := range []string{"/v1/articles/abc/state", "/v1/articles/0/state", "/v1/articles/1000000000/state", "/v1/articles/1.5/state"} {
		rec := a.do(http.MethodGet, path, "")
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"validation_error"`) || !strings.Contains(rec.Body.String(), `"details"`) {
			t.Errorf("%s: %d %s", path, rec.Code, rec.Body.String())
		}
	}
	rec := a.do(http.MethodGet, "/v1/articles/39000001/state", "")
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"code":"not_found"`) {
		t.Errorf("несуществующий артикул: %d %s", rec.Code, rec.Body.String())
	}
	for _, req := range [][2]string{{http.MethodGet, "/nope"}, {http.MethodGet, "/v1/attrs/batch"}, {http.MethodDelete, "/v1/keys"}} {
		rec = a.do(req[0], req[1], "")
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"code":"not_found"`) || rec.Header().Get("X-Request-Id") == "" {
			t.Errorf("%s %s: %d %s", req[0], req[1], rec.Code, rec.Body.String())
		}
	}
	if a.requests(ports.RouteOther, "404") != 3 {
		t.Errorf("неизвестные маршруты считаются с route=other: %v", a.requests(ports.RouteOther, "404"))
	}
}

func TestStateAfterEventAndDeletion(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	at := time.Date(2026, 1, 15, 10, 41, 8, 120e6, time.UTC)
	cells := a.norm.Normalize(normalize.Card{Specs: []normalize.Spec{{Name: dataset.Items, Value: "9 шт"}}})
	a.apply(&catalog.Row{Article: 30000301, Version: 2, UpdatedAt: at.UnixNano(), Cells: cells})
	st := a.state(30000301)
	if st.Version != 2 || st.Source != "overlay" || st.UpdatedAt != "2026-01-15T10:41:08.12Z" {
		t.Errorf("состояние после события: %+v", st)
	}
	if st.Cells["items_in_pack"].Value != 9.0 || st.Cells["country"].Status != "absent" {
		t.Errorf("ячейки после события: %+v", st.Cells)
	}

	a.apply(&catalog.Row{Article: 30000342, Version: 2, Deleted: true, Cells: make([]catalog.Cell, catalog.Len())})
	if rec := a.do(http.MethodGet, "/v1/articles/30000342/state", ""); rec.Code != http.StatusNotFound {
		t.Errorf("состояние удалённого артикула: код %d", rec.Code)
	}
	d := a.batch([]int64{30000342})
	equal(t, "not_found", d.NotFound, []int{0})
}

// Сценарий 22 контракта на уровне HTTP: читатели не видят рваных строк, пока
// идут публикации и перенос overlay в базу.
func TestConsistentReadOverHTTP(t *testing.T) {
	a := newAPI(t, "weight_kg", 1000)
	articles := seq(30000401, 20)
	linked := func(article, v int64) *catalog.Row {
		return &catalog.Row{Article: article, Version: v, UpdatedAt: v, Cells: []catalog.Cell{
			{Status: catalog.Present, Str: dataset.Countries[v%5]}, {Status: catalog.Present, Int: int32(v)},
			{Status: catalog.Present, Float: float64(v) + 0.5}, {Status: catalog.Present, Str: fmt.Sprintf("V-%d", v)},
		}}
	}
	write := func(v int64) {
		rows := make([]*catalog.Row, len(articles))
		for i, article := range articles {
			rows[i] = linked(article, v)
		}
		a.apply(rows...)
	}
	write(2)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	problems := make(chan string, 16)
	body, _ := json.Marshal(map[string]any{"articles": articles})
	for range 8 {
		wg.Go(func() {
			last := make([]float64, len(articles))
			for {
				select {
				case <-stop:
					return
				default:
				}
				rec := a.do(http.MethodPost, "/v1/attrs/batch", string(body))
				var d decoded
				if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &d) != nil {
					problems <- fmt.Sprintf("ответ %d", rec.Code)
					return
				}
				for p := range articles {
					v, ok := d.decode(t, "items_in_pack", p).value.(float64)
					if !ok {
						problems <- "ячейка items_in_pack не PRESENT"
						return
					}
					if d.decode(t, "weight_kg", p).value != v+0.5 || d.decode(t, "country", p).value != dataset.Countries[int(v)%5] ||
						d.decode(t, "certificate_code", p).value != fmt.Sprintf("V-%d", int(v)) {
						problems <- fmt.Sprintf("рваное чтение артикула %d на версии %v", articles[p], v)
						return
					}
					if v < last[p] {
						problems <- fmt.Sprintf("версия артикула %d убыла с %v до %v", articles[p], last[p], v)
						return
					}
					last[p] = v
				}
			}
		})
	}
	for v := int64(3); v <= 120; v++ {
		write(v)
		if v%10 == 0 {
			if _, err := a.core.WriteSnapshot(t.Context(), time.Now()); err != nil {
				t.Fatal(err)
			}
		}
	}
	close(stop)
	wg.Wait()
	close(problems)
	for p := range problems {
		t.Error(p)
	}
	if st := a.state(30000401); st.Version != 120 {
		t.Errorf("итоговая версия %d", st.Version)
	}
}
