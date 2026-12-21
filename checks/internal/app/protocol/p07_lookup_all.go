package protocol

import (
	"context"
	"fmt"
	"math/rand"
)

// Сценарий 7 lookup_all, этап 2: все 1000 артикулов по возрастанию и вперемешку.
func (r *Suite) lookupAll(ctx context.Context) error {
	all := r.m.Articles()
	if err := r.lookup(ctx, all, allKeys()); err != nil {
		return fmt.Errorf("все 1000 артикулов по возрастанию: %w", err)
	}
	rng := rand.New(rand.NewSource(7))
	rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	if err := r.lookup(ctx, all, allKeys()); err != nil {
		return fmt.Errorf("все 1000 артикулов вперемешку: %w", err)
	}
	return nil
}
