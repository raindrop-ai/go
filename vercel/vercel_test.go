package vercel

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type mintRequest struct {
	method, path, rawPath, query, auth, accept string
}

// mintServer answers each mint with handle(n) where n counts requests from 1.
func mintServer(t *testing.T, handle func(n int, w http.ResponseWriter)) (*minter, *fakeClock, func() []mintRequest) {
	t.Helper()
	var mu sync.Mutex
	var seen []mintRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, mintRequest{
			method: r.Method, path: r.URL.Path, rawPath: r.URL.EscapedPath(), query: r.URL.RawQuery,
			auth: r.Header.Get("Authorization"), accept: r.Header.Get("Accept"),
		})
		n := len(seen)
		mu.Unlock()
		handle(n, w)
	}))
	t.Cleanup(server.Close)
	clock := &fakeClock{now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}
	m := newMinter(server.URL+"/v1", server.Client())
	m.now = clock.Now
	t.Setenv("VERCEL_OIDC_TOKEN", "oidc-env")
	t.Setenv("VERCEL_OIDC_TOKEN_FILE", "")
	return m, clock, func() []mintRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]mintRequest(nil), seen...)
	}
}

func okToken(w http.ResponseWriter, token string, expiresIn int) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"token":%q,"tokenType":"Bearer","expiresIn":%d,"expiresAt":0}`, token, expiresIn)
}

func TestMintRequestShape(t *testing.T) {
	m, _, seen := mintServer(t, func(n int, w http.ResponseWriter) { okToken(w, "rt_1", 900) })

	token, err := m.token(context.Background(), "raindrop/STAGING", WithRole("writer"), WithTeamID("team_1"))
	if err != nil || token != "rt_1" {
		t.Fatalf("token = %q, %v", token, err)
	}
	req := seen()[0]
	if req.method != http.MethodPost {
		t.Fatalf("method %s", req.method)
	}
	if req.rawPath != "/v1/integrations/resources/raindrop%2FSTAGING/token" {
		t.Fatalf("path %s: the resource must be one encoded segment", req.rawPath)
	}
	if req.query != "role=writer&teamId=team_1" {
		t.Fatalf("query %s", req.query)
	}
	if req.auth != "Bearer oidc-env" || req.accept != "application/json" {
		t.Fatalf("headers auth=%q accept=%q", req.auth, req.accept)
	}
}

func TestCachesUntilTwoMinutesBeforeExpiryThenRefreshesInTheBackground(t *testing.T) {
	release := make(chan struct{})
	m, clock, seen := mintServer(t, func(n int, w http.ResponseWriter) {
		if n == 2 {
			<-release
		}
		okToken(w, fmt.Sprintf("rt_%d", n), 900)
	})
	ctx := context.Background()

	if token, _ := m.token(ctx, "raindrop"); token != "rt_1" {
		t.Fatalf("first token %q", token)
	}
	clock.Advance(12 * time.Minute)
	if token, _ := m.token(ctx, "raindrop"); token != "rt_1" || len(seen()) != 1 {
		t.Fatalf("a token with 3 minutes left should be reused without a request")
	}

	clock.Advance(90 * time.Second) // 90 s left
	for i := 0; i < 3; i++ {
		if token, err := m.token(ctx, "raindrop"); token != "rt_1" || err != nil {
			t.Fatalf("inside the background window the old token is returned, got %q %v", token, err)
		}
	}
	close(release)
	waitFor(t, func() bool {
		token, _ := m.token(ctx, "raindrop")
		return token == "rt_2"
	})
	if got := len(seen()); got != 2 {
		t.Fatalf("one background refresh expected, got %d requests", got)
	}
}

func TestWaitsForANewTokenInsideTheLastMinute(t *testing.T) {
	m, clock, seen := mintServer(t, func(n int, w http.ResponseWriter) { okToken(w, fmt.Sprintf("rt_%d", n), 900) })
	ctx := context.Background()
	_, _ = m.token(ctx, "raindrop")
	clock.Advance(14*time.Minute + 30*time.Second)
	token, err := m.token(ctx, "raindrop")
	if err != nil || token != "rt_2" || len(seen()) != 2 {
		t.Fatalf("with 30 s left the call should wait for a new token, got %q %v", token, err)
	}
}

func TestConcurrentCallsShareOneRequest(t *testing.T) {
	release := make(chan struct{})
	m, _, seen := mintServer(t, func(n int, w http.ResponseWriter) {
		<-release
		okToken(w, "rt_shared", 900)
	})
	var wg sync.WaitGroup
	var bad atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if token, err := m.token(context.Background(), "raindrop"); err != nil || token != "rt_shared" {
				bad.Add(1)
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if bad.Load() != 0 || len(seen()) != 1 {
		t.Fatalf("want 20 callers served by 1 request, got %d requests and %d bad", len(seen()), bad.Load())
	}
}

func TestFailuresAreNotCached(t *testing.T) {
	m, _, seen := mintServer(t, func(n int, w http.ResponseWriter) {
		if n == 1 {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"No resource found"}}`))
			return
		}
		okToken(w, "rt_2", 900)
	})
	_, err := m.token(context.Background(), "raindrop")
	var tokenErr *TokenError
	if !errors.As(err, &tokenErr) || tokenErr.Status != 404 || tokenErr.Code != "not_found" || tokenErr.Message != "No resource found" {
		t.Fatalf("want a not_found TokenError, got %#v", err)
	}
	if tokenErr.ErrorCode() != "not_found" || tokenErr.HTTPStatus() != 404 {
		t.Fatalf("accessors disagree with fields")
	}
	if token, err := m.token(context.Background(), "raindrop"); err != nil || token != "rt_2" || len(seen()) != 2 {
		t.Fatalf("a failure must not be cached, got %q %v", token, err)
	}
}

func TestFailedBackgroundRefreshKeepsTheOldTokenAndRetries(t *testing.T) {
	m, clock, seen := mintServer(t, func(n int, w http.ResponseWriter) {
		if n == 2 {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html>bad gateway</html>"))
			return
		}
		okToken(w, fmt.Sprintf("rt_%d", n), 900)
	})
	ctx := context.Background()
	_, _ = m.token(ctx, "raindrop")
	clock.Advance(13*time.Minute + 30*time.Second)
	if token, _ := m.token(ctx, "raindrop"); token != "rt_1" {
		t.Fatalf("got %q", token)
	}
	waitFor(t, func() bool { return len(seen()) == 2 })
	waitFor(t, func() bool {
		token, _ := m.token(ctx, "raindrop")
		return token == "rt_3"
	})
}

func TestErrorWithoutAnAPIErrorBody(t *testing.T) {
	m, _, _ := mintServer(t, func(n int, w http.ResponseWriter) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("nope"))
	})
	_, err := m.token(context.Background(), "raindrop")
	var tokenErr *TokenError
	if !errors.As(err, &tokenErr) || tokenErr.Code != "request_failed" || tokenErr.Status != 403 {
		t.Fatalf("got %#v", err)
	}
}

func TestOIDCTokenSources(t *testing.T) {
	m, _, seen := mintServer(t, func(n int, w http.ResponseWriter) { okToken(w, "rt", 900) })
	ctx := context.Background()

	t.Setenv("VERCEL_OIDC_TOKEN", "")
	_, err := m.token(ctx, "raindrop")
	var tokenErr *TokenError
	if !errors.As(err, &tokenErr) || tokenErr.Code != "missing_oidc_token" || len(seen()) != 0 {
		t.Fatalf("want missing_oidc_token without a request, got %v", err)
	}

	file := filepath.Join(t.TempDir(), "oidc")
	if err := os.WriteFile(file, []byte("oidc-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VERCEL_OIDC_TOKEN_FILE", file)
	if _, err := m.token(ctx, "a"); err != nil || seen()[0].auth != "Bearer oidc-file" {
		t.Fatalf("want the token file, got %v %#v", err, seen())
	}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Vercel-Oidc-Token", "oidc-request")
	m.observe(req)
	if _, err := m.token(ctx, "b"); err != nil || seen()[1].auth != "Bearer oidc-request" {
		t.Fatalf("want the observed request token first, got %v %#v", err, seen())
	}

	if _, err := m.token(ctx, "b", WithVercelToken("explicit")); err != nil || seen()[2].auth != "Bearer explicit" {
		t.Fatalf("WithVercelToken should win and be cached apart, got %v %#v", err, seen())
	}
}

func TestMiddlewareObservesTheRequestToken(t *testing.T) {
	saved := defaultMinter
	defaultMinter = newMinter("http://unused", http.DefaultClient)
	defer func() { defaultMinter = saved }()

	var called bool
	handler := Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("x-vercel-oidc-token", " oidc-mw ")
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if !called || defaultMinter.oidcToken() != "oidc-mw" {
		t.Fatalf("middleware should record the token and call next")
	}
}

func TestCallerContextOnlyBoundsItsOwnWait(t *testing.T) {
	release := make(chan struct{})
	m, _, seen := mintServer(t, func(n int, w http.ResponseWriter) {
		<-release
		okToken(w, "rt_late", 900)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := m.token(ctx, "raindrop"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want the caller's deadline, got %v", err)
	}
	close(release)
	waitFor(t, func() bool {
		token, err := m.token(context.Background(), "raindrop")
		return err == nil && token == "rt_late"
	})
	if len(seen()) != 1 {
		t.Fatalf("the abandoned mint should still be cached, got %d requests", len(seen()))
	}
}

func TestEmptyResource(t *testing.T) {
	_, err := IntegrationToken(context.Background(), "")
	var tokenErr *TokenError
	if !errors.As(err, &tokenErr) || tokenErr.Code != "invalid_resource" {
		t.Fatalf("got %v", err)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met in time")
}
