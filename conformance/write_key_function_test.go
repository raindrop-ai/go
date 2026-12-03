package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestDriverWriteKeyFunctionRotatesOnSetWriteKey(t *testing.T) {
	var mu sync.Mutex
	var auths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	t.Setenv("RAINDROP_WRITE_KEY", "rk_env")
	t.Setenv("RAINDROP_SINK_URL", server.URL)

	ctx := context.Background()
	d := &driver{}
	if err := d.execute(ctx, "init", map[string]any{"write_key_function": map[string]any{"throws": true}}); err != nil {
		t.Fatalf("init: %v", err)
	}
	defer func() { _ = d.client.Close() }()
	identify := func(user string) {
		t.Helper()
		if err := d.execute(ctx, "identify", map[string]any{"user_id": user, "traits": map[string]any{"plan": "pro"}}); err != nil {
			t.Fatalf("identify: %v", err)
		}
		if err := d.execute(ctx, "flush", nil); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}
	identify("u0")
	if err := d.execute(ctx, "set_write_key", map[string]any{"token": "tok-a"}); err != nil {
		t.Fatalf("set_write_key: %v", err)
	}
	identify("u1")
	if err := d.execute(ctx, "set_write_key", map[string]any{"token": "tok-b", "client": "default"}); err != nil {
		t.Fatalf("set_write_key: %v", err)
	}
	identify("u2")

	mu.Lock()
	defer mu.Unlock()
	if len(auths) != 2 || auths[0] != "Bearer tok-a" || auths[1] != "Bearer tok-b" {
		t.Fatalf("want nothing while the function throws, then tok-a, then tok-b; got %v", auths)
	}
}

func TestDriverWriteKeyFunctionArgs(t *testing.T) {
	t.Setenv("RAINDROP_WRITE_KEY", "rk_env")
	t.Setenv("RAINDROP_SINK_URL", "http://127.0.0.1:1")
	for name, spec := range map[string]any{
		"both":         map[string]any{"token": "a", "throws": true},
		"neither":      map[string]any{},
		"empty token":  map[string]any{"token": " "},
		"throws false": map[string]any{"throws": false},
		"not object":   "a",
	} {
		d := &driver{}
		if err := d.execute(context.Background(), "init", map[string]any{"write_key_function": spec}); err == nil {
			_ = d.client.Close()
			t.Fatalf("%s: init should fail", name)
		}
	}

	d := &driver{}
	if err := d.execute(context.Background(), "init", nil); err != nil {
		t.Fatalf("init: %v", err)
	}
	defer func() { _ = d.client.Close() }()
	if err := d.execute(context.Background(), "set_write_key", map[string]any{"token": "a"}); err == nil {
		t.Fatalf("set_write_key without init.write_key_function should fail")
	}
}
