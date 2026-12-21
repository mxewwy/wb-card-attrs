package httpsvc

import (
	"testing"

	"example.com/card-attrs/checks/internal/ports"
)

func TestDecodeBatch(t *testing.T) {
	body := `{"articles":[30000001,30000002,30000003,30000004,39000001],"not_found":[4],"cols":{
		"country":{"enc":"dict","dict":["Китай",""],"idx":[0,1,-1,-2,-1]},
		"items_in_pack":{"enc":"num","val":[0,1,null,null,null],"unparsed":[3]},
		"weight_kg":{"enc":"num","val":[0,0.5,null,null,null],"unparsed":[3]},
		"certificate_code":{"enc":"sparse","present":[1],"value":[""],"unparsed":[3]}}}`
	d, err := DecodeBatch([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	u, a, p := ports.Unparsed, ports.Absent, ports.Present
	want := []ports.Cells{
		{"country": p("Китай"), "items_in_pack": p(0), "weight_kg": p(0), "certificate_code": a},
		{"country": p(""), "items_in_pack": p(1), "weight_kg": p(0.5), "certificate_code": p("")},
		{"country": a, "items_in_pack": a, "weight_kg": a, "certificate_code": a},
		{"country": u, "items_in_pack": u, "weight_kg": u, "certificate_code": u},
		nil,
	}
	keys := []string{"country", "items_in_pack", "weight_kg", "certificate_code"}
	for i, w := range want {
		if (w == nil) != (d.Rows[i] == nil) || (w != nil && !w.Equal(d.Rows[i], keys)) {
			t.Errorf("позиция %d: %v, ожидалось %v", i, d.Rows[i], w)
		}
	}
	if len(d.NotFound) != 1 || d.NotFound[0] != 4 || d.Encs["certificate_code"] != "sparse" {
		t.Errorf("%+v", d)
	}
	for _, bad := range []string{
		`{"articles":[1],"not_found":[],"cols":{"country":{"enc":"dict","dict":["a","b"],"idx":[0]}}}`,                                   // значение без ссылки
		`{"articles":[1],"not_found":[],"cols":{"country":{"enc":"dict","dict":["a","a"],"idx":[0]}}}`,                                   // повтор в словаре
		`{"articles":[1],"not_found":[],"cols":{"items_in_pack":{"enc":"num","val":[1],"unparsed":[0]}}}`,                                // unparsed со значением
		`{"articles":[1,2],"not_found":[],"cols":{"certificate_code":{"enc":"sparse","present":[1,0],"value":["a","b"],"unparsed":[]}}}`, // не возрастает
		`{"articles":[1],"not_found":[0],"cols":{"items_in_pack":{"enc":"num","val":[1],"unparsed":[]}}}`,                                // нет филлера
		`{"articles":[1],"not_found":[],"cols":{"country":{"enc":"num","val":[1],"unparsed":[]}}}`,                                       // кодировка не по каталогу
	} {
		if _, err := DecodeBatch([]byte(bad)); err == nil {
			t.Errorf("ожидалась ошибка формы: %s", bad)
		}
	}
}
