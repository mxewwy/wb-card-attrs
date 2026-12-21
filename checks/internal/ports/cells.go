package ports

import (
	"fmt"
	"strconv"
	"strings"
)

// Статусы ячейки в ответах API.
const (
	StatusPresent  = "present"
	StatusAbsent   = "absent"
	StatusUnparsed = "unparsed"
)

// Значение Cell строка для строковых ключей и float64 для числовых; у
// статусов absent и unparsed значения нет. Так ячейка приходит и в теле
// состояния артикула.
type Cell struct {
	Status string `json:"status"`
	Value  any    `json:"value"`
}

// Present приводит целое значение к float64, как его раскодирует JSON.
func Present(v any) Cell {
	switch n := v.(type) {
	case int:
		return Cell{StatusPresent, float64(n)}
	default:
		return Cell{StatusPresent, v}
	}
}

// Ячейки без значения.
var (
	Absent   = Cell{Status: StatusAbsent}
	Unparsed = Cell{Status: StatusUnparsed}
)

func (c Cell) String() string {
	switch v := c.Value.(type) {
	case string:
		return fmt.Sprintf("%q", v)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	return strings.ToUpper(c.Status)
}

// Cells хранит ячейки артикула по именам ключей.
type Cells map[string]Cell

// Equal сравнивает ячейки по ключам keys.
func (c Cells) Equal(o Cells, keys []string) bool {
	for _, k := range keys {
		if c[k] != o[k] {
			return false
		}
	}
	return true
}
