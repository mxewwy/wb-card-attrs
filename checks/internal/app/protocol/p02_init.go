package protocol

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"

	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 2 init, этапы 2 и 3: schema_hash по правилу протокола,
// идемпотентный повторный Init и отказ на другой каталог.
func (r *Suite) init(ctx context.Context) error {
	req := &corev1.InitRequest{Keys: protoKeys(dataset.Keys())}
	resp, err := r.c.Init(ctx, req)
	if err != nil {
		return callErr("Init", err)
	}
	want := dataset.SchemaHash()
	if resp.GetSchemaHash() != want {
		return fail(ruleHash, want, resp.GetSchemaHash())
	}
	if resp.GetLoaded() {
		return fail("Init свежего ядра: loaded ложно, пока датасет не загружен", false, true)
	}
	r.hash = want
	again, err := r.c.Init(ctx, req)
	if err != nil {
		return callErr("повторный Init с тем же каталогом", err)
	}
	if again.GetSchemaHash() != want || again.GetLoaded() {
		return fail("повторный Init с тем же каталогом идемпотентен", fmt.Sprintf("schema_hash %s, loaded false", want), fmt.Sprintf("schema_hash %s, loaded %v", again.GetSchemaHash(), again.GetLoaded()))
	}
	other := append(protoKeys(dataset.Keys()), &corev1.Key{Name: "extra", Type: corev1.KeyType_KEY_TYPE_STRING, Encoding: corev1.Encoding_ENCODING_SPARSE})
	_, err = r.c.Init(ctx, &corev1.InitRequest{Keys: other})
	if e := wantCode("Init с другим каталогом", "Init с другим каталогом отвечает FAILED_PRECONDITION (core.proto, Init)", err, codes.FailedPrecondition); e != nil {
		return e
	}
	reordered := protoKeys(dataset.Keys())
	reordered[0], reordered[1] = reordered[1], reordered[0]
	_, err = r.c.Init(ctx, &corev1.InitRequest{Keys: reordered})
	if e := wantCode("Init с тем же набором ключей в другом порядке", "порядок ключей входит в каталог: другой порядок это другой каталог, FAILED_PRECONDITION", err, codes.FailedPrecondition); e != nil {
		return e
	}
	st, err := r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return callErr("Stats", err)
	}
	if st.GetReady() {
		return fail("Stats.ready истинно только после Init и загрузки датасета", false, true)
	}
	return nil
}
