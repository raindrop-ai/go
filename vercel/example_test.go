package vercel_test

import (
	"context"
	"net/http"

	raindrop "github.com/raindrop-ai/go"
	"github.com/raindrop-ai/go/vercel"
)

// On Vercel, authenticate with a short-lived resource token instead of a
// long-lived write key. ObserveRequest puts the deployment's OIDC token from
// the function's request on its context, so IntegrationToken can mint with it.
func ExampleIntegrationToken() {
	client, _ := raindrop.New(raindrop.WithWriteKeyFunc(func(ctx context.Context) (string, error) {
		return vercel.IntegrationToken(ctx, "raindrop")
	}))
	defer client.Close()

	// The body of a Vercel Function such as api/chat.go's Handler.
	handler := func(w http.ResponseWriter, r *http.Request) {
		r = vercel.ObserveRequest(r)
		_ = client.TrackAI(r.Context(), raindrop.AIEvent{UserID: "user-123", Input: "hi", Output: "hello"})
		_ = client.Flush(r.Context())
	}
	_ = handler
}
