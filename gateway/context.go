package gateway

import (
	"context"
	"fmt"
	"math/rand/v2"
)

type contextKey int

const requestIDKey contextKey = iota

func contextWithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

func requestIDFromContext(ctx context.Context) string {
	if id, ok := ctx.Value(requestIDKey).(string); ok {
		return id
	}
	return ""
}

func newRequestID() string {
	return fmt.Sprintf("%016x", rand.Uint64())
}
