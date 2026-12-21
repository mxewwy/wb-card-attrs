package protocol

import (
	"fmt"

	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Датасет проверки это строки файла бутстрапа (контракт, раздел 1.1) после
// нормализации с правилом конфликта варианта 1; ядро получает готовые строки.
const (
	firstArticle = dataset.FirstArticle
	lastArticle  = dataset.FirstArticle + dataset.Rows - 1
)

// Артикулы, которые меняют сценарии; все из датасета, кроме newArticle.
const (
	bumpedInBootstrap = 30000500 // версия 2 приходит в потоке бутстрапа
	updatedArticle    = 30000100 // версия 2 в apply_versions
	newArticle        = 40000001 // новый артикул в apply_versions
	returnedArticle   = 30000200 // удалён и возвращён в apply_versions
	deletedArticle    = 30000300 // удалён в apply_versions и остаётся удалённым
	fallbackArticle   = 30000700 // меняется между двумя версиями в snapshot_corrupted
	linkedFirst       = 30000901 // артикулы согласованного чтения linkedFirst..linkedLast
	linkedLast        = 30000950
)

// datasetRows возвращает строки файла бутстрапа в порядке файла.
func datasetRows() []*dataset.Row { return dataset.BootstrapRows(dataset.KeyWeight) }

// linked выводит все значения строки из версии v, как в сценариях 22 и 24:
// по ячейке видно, из какой версии она прочитана.
func linked(article, v int64) *dataset.Row {
	return dataset.LinkedRow(article, v, fmt.Sprintf("2026-02-01T00:00:%02dZ", v%60))
}

func deleted(article, v int64) *dataset.Row {
	return &dataset.Row{Article: article, Version: v, UpdatedAt: v, Deleted: true, Cells: make([]dataset.Cell, dataset.Len())}
}

func protoRows(rows ...*dataset.Row) []*corev1.Row {
	out := make([]*corev1.Row, len(rows))
	for i, r := range rows {
		out[i] = rowToProto(r)
	}
	return out
}

func rowToProto(r *dataset.Row) *corev1.Row {
	out := &corev1.Row{Article: r.Article, Version: r.Version, UpdatedAtUnixNano: r.UpdatedAt, Deleted: r.Deleted}
	if r.Deleted {
		return out
	}
	out.Cells = make([]*corev1.Cell, len(r.Cells))
	for i, c := range r.Cells {
		out.Cells[i] = &corev1.Cell{Status: corev1.CellStatus(c.Status), StrValue: c.Str, IntValue: c.Int, FloatValue: c.Float}
	}
	return out
}

var (
	keyTypes  = map[dataset.Type]corev1.KeyType{dataset.TypeString: corev1.KeyType_KEY_TYPE_STRING, dataset.TypeInt: corev1.KeyType_KEY_TYPE_INT, dataset.TypeFloat: corev1.KeyType_KEY_TYPE_FLOAT}
	encodings = map[dataset.Encoding]corev1.Encoding{dataset.EncDict: corev1.Encoding_ENCODING_DICT, dataset.EncNum: corev1.Encoding_ENCODING_NUM, dataset.EncSparse: corev1.Encoding_ENCODING_SPARSE}
)

func protoKeys(keys []dataset.Key) []*corev1.Key {
	out := make([]*corev1.Key, len(keys))
	for i, k := range keys {
		out[i] = &corev1.Key{Name: k.Name, Type: keyTypes[k.Type], Encoding: encodings[k.Encoding]}
	}
	return out
}

var seq = dataset.Seq

func allKeys() []uint32 {
	out := make([]uint32, dataset.Len())
	for i := range out {
		out[i] = uint32(i)
	}
	return out
}
