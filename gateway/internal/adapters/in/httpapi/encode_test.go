package httpapi

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"example.com/card-attrs/gateway/internal/ports"
)

func dict(d []string, idx ...int32) ports.Column {
	return ports.Column{Dict: &ports.DictColumn{Dict: d, Idx: idx}}
}

func num(val []float64, valid []bool, unparsed ...uint32) ports.Column {
	return ports.Column{Num: &ports.NumColumn{Val: val, Valid: valid, Unparsed: unparsed}}
}

func sparse(present []uint32, value []string, unparsed ...uint32) ports.Column {
	return ports.Column{Sparse: &ports.SparseColumn{Present: present, Value: value, Unparsed: unparsed}}
}

func TestAppendColumnJSON(t *testing.T) {
	cases := []struct {
		name string
		col  ports.Column
		json string
	}{
		{"dict: значение, пустая строка, ABSENT, UNPARSED", dict([]string{"Китай", ""}, 0, 1, -1, -2), `{"enc":"dict","dict":["Китай",""],"idx":[0,1,-1,-2]}`},
		{"dict: пустая колонка", dict(nil), `{"enc":"dict","dict":[],"idx":[]}`},
		{"num: целые", num([]float64{4, 6, -3}, []bool{true, true, true}), `{"enc":"num","val":[4,6,-3],"unparsed":[]}`},
		{"num: законный ноль, null, UNPARSED", num([]float64{0, 1, 0, 0}, []bool{true, true, false, false}, 3), `{"enc":"num","val":[0,1,null,null],"unparsed":[3]}`},
		{"num: дробные без лишних нулей", num([]float64{6.5, 7.75, 6, 0, 18.4}, []bool{true, true, true, true, true}), `{"enc":"num","val":[6.5,7.75,6,0,18.4],"unparsed":[]}`},
		{"num: очень большие и малые числа", num([]float64{1e21, 1e-7, 123456789.125}, []bool{true, true, true}), `{"enc":"num","val":[1e+21,1e-07,123456789.125],"unparsed":[]}`},
		{"sparse: два значения", sparse([]uint32{0, 2}, []string{"RU-D-CN-30000105", "RU-D-CN-30000110"}), `{"enc":"sparse","present":[0,2],"value":["RU-D-CN-30000105","RU-D-CN-30000110"],"unparsed":[]}`},
		{"sparse: пустая строка и UNPARSED", sparse([]uint32{1}, []string{""}, 3), `{"enc":"sparse","present":[1],"value":[""],"unparsed":[3]}`},
		{"sparse: кавычки и перевод строки экранируются", sparse([]uint32{0}, []string{"a\"b\nc"}), `{"enc":"sparse","present":[0],"value":["a\"b\nc"],"unparsed":[]}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := appendColumn(nil, c.col)
			if string(got) != c.json {
				t.Errorf("JSON %s, ожидалось %s", got, c.json)
			}
			var a, b any
			if json.Unmarshal(got, &a) != nil || json.Unmarshal([]byte(c.json), &b) != nil || !reflect.DeepEqual(a, b) {
				t.Errorf("колонка не JSON или не равна ожидаемой: %s", got)
			}
		})
	}
}

func TestAppendFloatNonFinite(t *testing.T) {
	for _, f := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if got := string(appendFloat(nil, f)); got != "null" {
			t.Errorf("appendFloat(%v) = %s", f, got)
		}
	}
}

// TestCellCounts проверяет подсчёт ячеек для batch_cells_total по
// закодированным колонкам: позиция 1 это ненайденный артикул.
func TestCellCounts(t *testing.T) {
	var c ports.BatchCells
	countCells(&c, dict([]string{"Китай"}, 0, -1, -2, -1), 4, 1)
	countCells(&c, num([]float64{1, 0, 0, 0}, []bool{true, false, false, false}, 2), 4, 1)
	countCells(&c, sparse([]uint32{0}, []string{"x"}, 2), 4, 1)
	if c != (ports.BatchCells{Present: 3, Absent: 3, Unparsed: 3, NotFound: 3}) {
		t.Errorf("счётчики: %+v", c)
	}
}
