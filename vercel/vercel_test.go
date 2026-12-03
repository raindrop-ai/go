package vercel

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/raindrop-ai/go/internal/keyctx"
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

func jwtWithExp(exp time.Time) string {
	payload := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"exp":%d}`, exp.Unix())))
	return "eyJhbGciOiJSUzI1NiJ9." + payload + ".sig"
}

func TestOIDCTokenSources(t *testing.T) {
	m, clock, seen := mintServer(t, func(n int, w http.ResponseWriter) { okToken(w, "rt", 900) })
	ctx := context.Background()
	lastAuth := func() string { s := seen(); return s[len(s)-1].auth }

	t.Setenv("VERCEL_OIDC_TOKEN", "")
	_, err := m.token(ctx, "a")
	var tokenErr *TokenError
	if !errors.As(err, &tokenErr) || tokenErr.Code != "missing_oidc_token" || len(seen()) != 0 {
		t.Fatalf("want missing_oidc_token without a request, got %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Vercel-Oidc-Token", "oidc-request")
	observed := m.observe(req)
	if _, err := m.token(context.Background(), "b"); err != nil || lastAuth() != "Bearer oidc-request" {
		t.Fatalf("outside a request the newest observed token is used, got %v", err)
	}

	t.Setenv("VERCEL_OIDC_TOKEN", "oidc-env")
	if _, err := m.token(ctx, "c"); err != nil || lastAuth() != "Bearer oidc-env" {
		t.Fatalf("the env token comes before the observed one, got %v", err)
	}

	file := filepath.Join(t.TempDir(), "oidc")
	if err := os.WriteFile(file, []byte("oidc-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VERCEL_OIDC_TOKEN_FILE", file)
	if _, err := m.token(ctx, "d"); err != nil || lastAuth() != "Bearer oidc-file" {
		t.Fatalf("the token file comes before the env token, got %v", err)
	}

	if _, err := m.token(observed.Context(), "e"); err != nil || lastAuth() != "Bearer oidc-request" {
		t.Fatalf("the request's own token comes first, got %v", err)
	}

	if _, err := m.token(ctx, "f", WithVercelToken("explicit")); err != nil || lastAuth() != "Bearer explicit" {
		t.Fatalf("WithVercelToken should win, got %v", err)
	}

	if err := os.WriteFile(file, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := len(seen())
	if _, err := m.token(ctx, "g"); !errors.As(err, &tokenErr) || tokenErr.Code != "missing_oidc_token" || len(seen()) != before {
		t.Fatalf("an empty token file is an error, not a fall-through to the env token: %v", err)
	}

	t.Setenv("VERCEL_OIDC_TOKEN_FILE", "")
	t.Setenv("VERCEL_OIDC_TOKEN", jwtWithExp(clock.Now().Add(-time.Second)))
	if _, err := m.token(ctx, "h"); !errors.As(err, &tokenErr) || tokenErr.Code != "expired_oidc_token" {
		t.Fatalf("want expired_oidc_token, got %v", err)
	}
	t.Setenv("VERCEL_OIDC_TOKEN", jwtWithExp(clock.Now().Add(time.Hour)))
	if _, err := m.token(ctx, "i"); err != nil {
		t.Fatalf("an unexpired JWT should be used: %v", err)
	}
}

func TestRejectedTokenForcesANewMint(t *testing.T) {
	m, _, seen := mintServer(t, func(n int, w http.ResponseWriter) { okToken(w, fmt.Sprintf("rt_%d", n), 900) })
	ctx := context.Background()
	if token, _ := m.token(ctx, "raindrop"); token != "rt_1" {
		t.Fatalf("got %q", token)
	}
	token, err := m.token(keyctx.WithRejected(ctx), "raindrop")
	if err != nil || token != "rt_2" || len(seen()) != 2 {
		t.Fatalf("a rejected token should be replaced right away, got %q %v", token, err)
	}
	if token, _ := m.token(ctx, "raindrop"); token != "rt_2" {
		t.Fatalf("the new token should be cached, got %q", token)
	}
}

type panicOnce struct {
	panicked atomic.Bool
	next     http.RoundTripper
}

func (p *panicOnce) RoundTrip(r *http.Request) (*http.Response, error) {
	if p.panicked.CompareAndSwap(false, true) {
		panic("SECRET in a panic")
	}
	return p.next.RoundTrip(r)
}

func TestAPanickingMintDoesNotWedgeTheCache(t *testing.T) {
	m, _, _ := mintServer(t, func(n int, w http.ResponseWriter) { okToken(w, "rt_ok", 900) })
	m.client = &http.Client{Transport: &panicOnce{next: http.DefaultTransport}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := m.token(ctx, "raindrop")
	var tokenErr *TokenError
	if !errors.As(err, &tokenErr) || tokenErr.Code != "request_failed" || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("want a request_failed error without the panic value, got %v", err)
	}
	if token, err := m.token(ctx, "raindrop"); err != nil || token != "rt_ok" {
		t.Fatalf("the next call should mint again, got %q %v", token, err)
	}
}

func TestTransportFailureIsATokenError(t *testing.T) {
	m := newMinter("http://127.0.0.1:1/v1", &http.Client{Timeout: time.Second})
	_, err := m.token(context.Background(), "raindrop", WithVercelToken("x"))
	var tokenErr *TokenError
	if !errors.As(err, &tokenErr) || tokenErr.Code != "request_failed" || tokenErr.Err == nil || tokenErr.Status != 0 {
		t.Fatalf("got %#v", err)
	}
}

func TestEncodeURIComponentMatchesJavaScript(t *testing.T) {
	cases := map[string]string{
		"raindrop":         "raindrop",
		"raindrop/STAGING": "raindrop%2FSTAGING",
		"a b+c=d&e:f@g$h":  "a%20b%2Bc%3Dd%26e%3Af%40g%24h",
		"-_.!~*'()":        "-_.!~*'()",
		"é":                "%C3%A9",
	}
	for in, want := range cases {
		if got := encodeURIComponent(in); got != want {
			t.Fatalf("encodeURIComponent(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestMiddlewareObservesTheRequestToken(t *testing.T) {
	saved := defaultMinter
	defaultMinter = newMinter("http://unused", http.DefaultClient)
	defer func() { defaultMinter = saved }()
	t.Setenv("VERCEL_OIDC_TOKEN", "")
	t.Setenv("VERCEL_OIDC_TOKEN_FILE", "")

	var inner context.Context
	handler := Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { inner = r.Context() }))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("x-vercel-oidc-token", " oidc-mw ")
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if inner == nil {
		t.Fatalf("next was not called")
	}
	if token, err := defaultMinter.oidcToken(inner); err != nil || token != "oidc-mw" {
		t.Fatalf("the request context should carry the token, got %q %v", token, err)
	}
	if token, err := defaultMinter.oidcToken(context.Background()); err != nil || token != "oidc-mw" {
		t.Fatalf("the token should be remembered for sends outside the request, got %q %v", token, err)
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
