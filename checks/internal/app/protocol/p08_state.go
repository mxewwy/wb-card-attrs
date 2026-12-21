package protocol

import (
	"context"

	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 8 state, этап 2: State артикулов из базы и отсутствующего.
func (r *Suite) state(ctx context.Context) error {
	for _, a := range []int64{firstArticle, 30000004, 30000005, bumpedInBootstrap, 1} {
		if err := r.checkState(ctx, a, corev1.Source_SOURCE_BASE); err != nil {
			return err
		}
	}
	return nil
}
