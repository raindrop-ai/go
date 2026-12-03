// Package keyctx carries, on a context, that the write key a send used was
// just rejected, so a key function that caches keys returns a fresh one.
package keyctx

import "context"

type rejectedKey struct{}

// WithRejected marks ctx: the previous key got HTTP 401.
func WithRejected(ctx context.Context) context.Context {
	return context.WithValue(ctx, rejectedKey{}, true)
}

// Rejected reports whether ctx carries WithRejected.
func Rejected(ctx context.Context) bool {
	rejected, _ := ctx.Value(rejectedKey{}).(bool)
	return rejected
}
