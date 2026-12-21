package httpsvc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

type batchResponse struct {
	Articles []int64                    `json:"articles"`
	NotFound []int                      `json:"not_found"`
	Cols     map[string]json.RawMessage `json:"cols"`
}

type column struct {
	Enc      string     `json:"enc"`
	Dict     []string   `json:"dict"`
	Idx      []int      `json:"idx"`
	Val      []*float64 `json:"val"`
	Unparsed []int      `json:"unparsed"`
	Present  []int      `json:"present"`
	Value    []string   `json:"value"`
}

// Кодировку колонки задаёт каталог контракта, а не сервис.
var wantEnc = func() map[string]string {
	out := map[string]string{}
	for _, k := range dataset.Keys() {
		out[k.Name] = string(k.Encoding)
	}
	return out
}()

func increasing(a []int, n int) bool {
	for i, p := range a {
		if p < 0 || p >= n || (i > 0 && a[i-1] >= p) {
			return false
		}
	}
	return true
}

// DecodeBatch разбирает тело ответа и проверяет форму колонок по контракту,
// раздел 2.
func DecodeBatch(body []byte) (*ports.Batch, error) {
	var br batchResponse
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&br); err != nil {
		return nil, fmt.Errorf("тело ответа батча не разбирается: %w", err)
	}
	if br.Articles == nil || br.NotFound == nil || br.Cols == nil {
		return nil, errors.New("в ответе батча нет articles, not_found или cols")
	}
	n := len(br.Articles)
	if !increasing(br.NotFound, n) {
		return nil, fmt.Errorf("not_found %v не возрастающий список позиций", br.NotFound)
	}
	d := &ports.Batch{Articles: br.Articles, NotFound: br.NotFound, Encs: map[string]string{}, Rows: make([]ports.Cells, n)}
	notFound := map[int]bool{}
	for _, p := range br.NotFound {
		notFound[p] = true
	}
	for p := range d.Rows {
		d.Rows[p] = ports.Cells{}
	}
	for key, raw := range br.Cols {
		var c column
		if err := json.Unmarshal(raw, &c); err != nil {
			return nil, fmt.Errorf("колонка %s не разбирается: %w", key, err)
		}
		d.Encs[key] = c.Enc
		if want, ok := wantEnc[key]; !ok || c.Enc != want {
			return nil, fmt.Errorf("колонка %s: enc %q, по каталогу %q", key, c.Enc, want)
		}
		col := make([]ports.Cell, n)
		switch c.Enc {
		case "dict":
			if c.Dict == nil || len(c.Idx) != n {
				return nil, fmt.Errorf("колонка %s: длина idx %d, артикулов %d, dict %v", key, len(c.Idx), n, c.Dict)
			}
			used := make([]bool, len(c.Dict))
			seen := map[string]bool{}
			for _, s := range c.Dict {
				if seen[s] {
					return nil, fmt.Errorf("колонка %s: повтор %q в dict", key, s)
				}
				seen[s] = true
			}
			for p, ix := range c.Idx {
				switch {
				case ix >= 0 && ix < len(c.Dict):
					used[ix] = true
					col[p] = ports.Present(c.Dict[ix])
				case ix == -1:
					col[p] = ports.Absent
				case ix == -2:
					col[p] = ports.Unparsed
				default:
					return nil, fmt.Errorf("колонка %s: idx[%d] = %d вне диапазона -2..%d", key, p, ix, len(c.Dict)-1)
				}
			}
			for i, u := range used {
				if !u {
					return nil, fmt.Errorf("колонка %s: значение dict[%d] = %q без ссылки из idx", key, i, c.Dict[i])
				}
			}
		case "num":
			if len(c.Val) != n || c.Unparsed == nil {
				return nil, fmt.Errorf("колонка %s: длина val %d, артикулов %d, unparsed %v", key, len(c.Val), n, c.Unparsed)
			}
			if !increasing(c.Unparsed, n) {
				return nil, fmt.Errorf("колонка %s: unparsed %v не возрастающий список позиций", key, c.Unparsed)
			}
			for p, v := range c.Val {
				if v != nil {
					col[p] = ports.Present(*v)
				} else {
					col[p] = ports.Absent
				}
			}
			for _, p := range c.Unparsed {
				if c.Val[p] != nil {
					return nil, fmt.Errorf("колонка %s: позиция %d в unparsed, но val не null", key, p)
				}
				col[p] = ports.Unparsed
			}
		case "sparse":
			if c.Present == nil || c.Value == nil || c.Unparsed == nil {
				return nil, fmt.Errorf("колонка %s: нет present, value или unparsed", key)
			}
			if !increasing(c.Present, n) || !increasing(c.Unparsed, n) {
				return nil, fmt.Errorf("колонка %s: present %v и unparsed %v должны быть возрастающими списками позиций", key, c.Present, c.Unparsed)
			}
			if len(c.Value) != len(c.Present) {
				return nil, fmt.Errorf("колонка %s: длина value %d, длина present %d", key, len(c.Value), len(c.Present))
			}
			for p := range col {
				col[p] = ports.Absent
			}
			for i, p := range c.Present {
				col[p] = ports.Present(c.Value[i])
			}
			for _, p := range c.Unparsed {
				if col[p].Status == ports.StatusPresent {
					return nil, fmt.Errorf("колонка %s: позиция %d и в present, и в unparsed", key, p)
				}
				col[p] = ports.Unparsed
			}
		}
		for p := range col {
			if notFound[p] && col[p] != ports.Absent {
				return nil, fmt.Errorf("колонка %s: на позиции %d из not_found нет филлера: %v", key, p, col[p])
			}
			d.Rows[p][key] = col[p]
		}
	}
	for p := range d.Rows {
		if notFound[p] {
			d.Rows[p] = nil
		}
	}
	return d, nil
}
