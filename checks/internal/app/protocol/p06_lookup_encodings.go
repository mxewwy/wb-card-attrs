package protocol

import (
	"context"
	"fmt"
	"slices"

	"example.com/card-attrs/internal/dataset"
)

// Сценарий 6 lookup_encodings, этап 2: колонки dict, num и sparse на особых
// артикулах вперемешку с отсутствующими.
func (r *Suite) lookupEncodings(ctx context.Context) error {
	// Особые артикулы контракта, раздел 1.1: на них есть PRESENT, ABSENT и
	// UNPARSED по каждому ключу, законный 0 и пустая строка.
	special := seq(firstArticle, 12)
	for ki, k := range dataset.Keys() {
		seen := map[dataset.Status]bool{}
		for _, a := range special {
			row, _ := r.m.Visible(a)
			seen[row.Cells[ki].Status] = true
		}
		if len(seen) != 3 {
			return fmt.Errorf("датасет проверки: у ключа %s на особых артикулах не все три статуса (%v); это ошибка corecheck, не ядра", k.Name, seen)
		}
	}
	mixed := []int64{30000004, 1, 30000001, 30000012, 999999999, 30000003, 30000002, 30000008, 30000011, 30000009, 30000005, 30000006, 30000007, 30000010, 30000020}
	if err := r.lookup(ctx, mixed, []uint32{3, 0, 2, 1}); err != nil {
		return fmt.Errorf("артикулы вперемешку с отсутствующими, ключи в обратном порядке: %w", err)
	}
	rev := slices.Clone(special)
	slices.Reverse(rev)
	if err := r.lookup(ctx, rev, []uint32{1}); err != nil {
		return fmt.Errorf("один ключ, позиции в обратном порядке: %w", err)
	}
	if err := r.lookup(ctx, []int64{1, 2, 3}, allKeys()); err != nil {
		return fmt.Errorf("ни один артикул не найден: %w", err)
	}
	return nil
}
