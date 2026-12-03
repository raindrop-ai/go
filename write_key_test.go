package raindrop

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/raindrop-ai/go/internal/keyctx"
)

type authRecord struct {
	path string
	auth string
}

// newAuthRecordingServer records each request's path and Authorization header
// and answers with status(auth), or 200 when status is nil.
func newAuthRecordingServer(t *testing.T, status func(auth string) int) (*httptest.Server, func() []authRecord) {
	t.Helper()
	var mu sync.Mutex
	var records []authRecord
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		auth := r.Header.Get("Authorization")
		mu.Lock()
		records = append(records, authRecord{path: r.URL.Path, auth: auth})
		mu.Unlock()
		code := http.StatusOK
		if status != nil {
			code = status(auth)
		}
		w.WriteHeader(code)
	}))
	return server, func() []authRecord {
		mu.Lock()
		defer mu.Unlock()
		return append([]authRecord(nil), records...)
	}
}

func TestWriteKeyFuncAuthorizesEveryRequest(t *testing.T) {
	server, snapshot := newAuthRecordingServer(t, nil)
	defer server.Close()

	var calls atomic.Int32
	client := newTestClient(t, server.URL+"/", WithWriteKeyFunc(func(context.Context) (string, error) {
		calls.Add(1)
		return " tok_vercel ", nil
	}))
	defer func() { _ = client.Close() }()

	exerciseEveryRequestSite(t, client)

	records := snapshot()
	if len(records) == 0 {
		t.Fatalf("expected requests")
	}
	for _, rec := range records {
		if rec.auth != "Bearer tok_vercel" {
			t.Fatalf("request to %s sent %q", rec.path, rec.auth)
		}
	}
	if got := calls.Load(); got < int32(len(records)) {
		t.Fatalf("write key function called %d times for %d sends; want one call per send", got, len(records))
	}
}

type codedTestError struct{}

func (codedTestError) Error() string     { return "mint failed: SECRET-do-not-log" }
func (codedTestError) ErrorCode() string { return "not_found" }
func (codedTestError) HTTPStatus() int   { return 404 }

func TestWriteKeyFuncFailureDropsSendAndNeverLogsTheMessage(t *testing.T) {
	server, snapshot := newAuthRecordingServer(t, nil)
	defer server.Close()

	var logs bytes.Buffer
	var calls atomic.Int32
	client := newTestClient(t, server.URL+"/",
		WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
		WithWriteKeyFunc(func(context.Context) (string, error) {
			calls.Add(1)
			return "", codedTestError{}
		}),
	)
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	if err := client.TrackAI(ctx, AIEvent{EventID: "evt_1", UserID: "u", Event: "chat", Input: "hi"}); err != nil {
		t.Fatalf("track: %v", err)
	}
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if len(snapshot()) != 0 {
		t.Fatalf("a send without a key reached ingest: %#v", snapshot())
	}
	out := logs.String()
	if strings.Contains(out, "SECRET") {
		t.Fatalf("the function's error message was logged: %s", out)
	}
	if !strings.Contains(out, "not_found") || !strings.Contains(out, "HTTP 404") {
		t.Fatalf("warning should name the error code and status, got: %s", out)
	}

	if err := client.TrackAI(ctx, AIEvent{EventID: "evt_2", UserID: "u", Event: "chat", Input: "hi"}); err != nil {
		t.Fatalf("track: %v", err)
	}
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("each send should call the function again; got %d calls", got)
	}
}

func TestWriteKeyFuncResendsOnceAfter401WithANewKey(t *testing.T) {
	server, snapshot := newAuthRecordingServer(t, func(auth string) int {
		if auth == "Bearer tok_new" {
			return http.StatusOK
		}
		return http.StatusUnauthorized
	})
	defer server.Close()

	var calls atomic.Int32
	var rejectedOnSecond atomic.Bool
	client := newTestClient(t, server.URL+"/", WithWriteKeyFunc(func(ctx context.Context) (string, error) {
		if calls.Add(1) == 1 {
			if KeyRejected(ctx) {
				t.Errorf("the first call must not say the key was rejected")
			}
			return "tok_old", nil
		}
		rejectedOnSecond.Store(KeyRejected(ctx))
		return "tok_new", nil
	}))
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	if err := client.Identify(ctx, User{UserID: "u"}); err != nil {
		t.Fatalf("identify: %v", err)
	}
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	records := snapshot()
	if len(records) != 2 || records[0].auth != "Bearer tok_old" || records[1].auth != "Bearer tok_new" {
		t.Fatalf("want one 401 then one resend with the new key, got %#v", records)
	}
	if !rejectedOnSecond.Load() {
		t.Fatalf("the call after a 401 should see KeyRejected(ctx)")
	}
}

func TestWriteKeyFuncFailingAfter401IsWarnedAndDropped(t *testing.T) {
	server, snapshot := newAuthRecordingServer(t, func(string) int { return http.StatusUnauthorized })
	defer server.Close()

	var logs bytes.Buffer
	var calls atomic.Int32
	client := newTestClient(t, server.URL+"/",
		WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
		WithWriteKeyFunc(func(context.Context) (string, error) {
			if calls.Add(1) == 1 {
				return "tok_old", nil
			}
			return "", codedTestError{}
		}),
	)
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	if err := client.Identify(ctx, User{UserID: "u"}); err != nil {
		t.Fatalf("identify: %v", err)
	}
	_ = client.Flush(ctx)
	if got := len(snapshot()); got != 1 {
		t.Fatalf("want only the first request, got %d", got)
	}
	if out := logs.String(); !strings.Contains(out, "not_found") || strings.Contains(out, "SECRET") {
		t.Fatalf("the failed refresh should be warned about without its message: %s", out)
	}
}

type ctxValueKey struct{}

func TestWriteKeyFuncGetsTheSendContextValuesButNotItsCancellation(t *testing.T) {
	var gotValue atomic.Value
	var gotDeadline atomic.Bool
	source := newWriteKeySource("", func(ctx context.Context) (string, error) {
		gotValue.Store(ctx.Value(ctxValueKey{}))
		_, ok := ctx.Deadline()
		gotDeadline.Store(ok)
		return "tok", nil
	})
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxValueKey{}, "from-send"))
	defer cancel()
	if _, err := source.resolve(ctx); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if gotValue.Load() != "from-send" || !gotDeadline.Load() {
		t.Fatalf("want the send's values and the 10s deadline, got %v %v", gotValue.Load(), gotDeadline.Load())
	}
}

func TestAStuckWriteKeyFuncDoesNotStartACallPerSend(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	source := newWriteKeySource("", func(context.Context) (string, error) {
		calls.Add(1)
		<-release
		return "tok", nil
	})
	source.timeout = 20 * time.Millisecond
	for i := 0; i < 3; i++ {
		if _, err := source.resolve(context.Background()); err == nil || !strings.Contains(err.Error(), "did not return within") {
			t.Fatalf("send %d: want a timeout, got %v", i, err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("while the function is stuck, sends must not start new calls; got %d", got)
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if key, err := source.resolve(context.Background()); err == nil && key == "tok" {
			if got := calls.Load(); got != 2 {
				t.Fatalf("once it returns, the next send calls again; got %d calls", got)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the function was never called again after it returned")
}

func TestWriteKeyFuncSameKeyAfter401IsNotResent(t *testing.T) {
	server, snapshot := newAuthRecordingServer(t, func(string) int { return http.StatusUnauthorized })
	defer server.Close()

	var calls atomic.Int32
	client := newTestClient(t, server.URL+"/", WithWriteKeyFunc(func(context.Context) (string, error) {
		calls.Add(1)
		return "tok_same", nil
	}))
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	if err := client.Identify(ctx, User{UserID: "u"}); err != nil {
		t.Fatalf("identify: %v", err)
	}
	_ = client.Flush(ctx)
	if got := len(snapshot()); got != 1 {
		t.Fatalf("a 401 with an unchanged key must not be resent; got %d requests", got)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("want the function asked once more after the 401; got %d calls", got)
	}
}

func TestWriteKeyFuncEnablesClientAndKeepsTokensOffTheLocalMirror(t *testing.T) {
	cloud, cloudRecords := newAuthRecordingServer(t, nil)
	defer cloud.Close()
	local, localRecords := newAuthRecordingServer(t, nil)
	defer local.Close()

	client, err := New(
		WithEndpoint(cloud.URL+"/"),
		WithLocalWorkshopURL(local.URL+"/"),
		WithPartialFlushInterval(0),
		WithTraceFlushInterval(0),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		WithWriteKeyFunc(func(context.Context) (string, error) { return "tok_vercel", nil }),
	)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer func() { _ = client.Close() }()
	if !client.Enabled() {
		t.Fatalf("a client with only a write key function should be enabled")
	}

	ctx := context.Background()
	if err := client.Identify(ctx, User{UserID: "u"}); err != nil {
		t.Fatalf("identify: %v", err)
	}
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if recs := cloudRecords(); len(recs) == 0 || recs[0].auth != "Bearer tok_vercel" {
		t.Fatalf("cloud should get the token, got %#v", recs)
	}
	for _, rec := range localRecords() {
		if rec.auth != "" {
			t.Fatalf("the local mirror got a key function's token: %#v", rec)
		}
	}
}

func TestWithWriteKeyAndFuncReplaceEachOther(t *testing.T) {
	cfg := defaultConfig()
	fn := func(context.Context) (string, error) { return "tok", nil }
	for _, opt := range []Option{WithWriteKeyFunc(fn), WithWriteKey("rk_static")} {
		_ = opt(&cfg)
	}
	if cfg.writeKeyFunc != nil || cfg.writeKey != "rk_static" {
		t.Fatalf("WithWriteKey should replace an earlier function")
	}
	_ = WithWriteKeyFunc(fn)(&cfg)
	if cfg.writeKeyFunc == nil || cfg.writeKey != "" {
		t.Fatalf("WithWriteKeyFunc should replace an earlier key")
	}
	_ = WithWriteKeyFunc(nil)(&cfg)
	if cfg.writeKeyFunc == nil {
		t.Fatalf("WithWriteKeyFunc(nil) should be ignored")
	}
}

func TestWriteKeySourceSharesOneRunningCall(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	source := newWriteKeySource("", func(context.Context) (string, error) {
		calls.Add(1)
		<-release
		return "tok", nil
	})

	const senders = 16
	var wg sync.WaitGroup
	errs := make(chan error, senders)
	for i := 0; i < senders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key, err := source.resolve(context.Background())
			if err == nil && key != "tok" {
				err = errors.New("wrong key " + key)
			}
			errs <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("concurrent sends should share one call; got %d", got)
	}
	if _, err := source.resolve(context.Background()); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("a settled call's answer must not be reused; got %d calls", got)
	}
}

func TestWriteKeySourceDeadlineKeepsThePayload(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	source := newWriteKeySource("", func(context.Context) (string, error) {
		<-release
		return "tok", nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := source.resolve(ctx)
	if !isUnsent(err) || isPermanentRejection(err) {
		t.Fatalf("running out of time while waiting for the key should keep the payload, got %v", err)
	}
}

func TestWriteKeySourceFailures(t *testing.T) {
	tests := []struct {
		name string
		fn   WriteKeyFunc
		want string
	}{
		{"error", func(context.Context) (string, error) { return "", errors.New("boom SECRET") }, "returned an error (*errors.errorString)"},
		{"empty", func(context.Context) (string, error) { return "  ", nil }, "returned an empty key"},
		{"header unsafe", func(context.Context) (string, error) { return "tok\nX-Evil: 1", nil }, "cannot carry"},
		{"panic", func(context.Context) (string, error) { panic("SECRET") }, "panicked"},
		{"timeout", func(ctx context.Context) (string, error) {
			select {}
		}, "did not return within"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := newWriteKeySource("", tt.fn)
			source.timeout = 30 * time.Millisecond
			_, err := source.resolve(context.Background())
			var keyErr *writeKeyError
			if !errors.As(err, &keyErr) || !isPermanentRejection(err) {
				t.Fatalf("want a dropped send, got %v", err)
			}
			if !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), "SECRET") {
				t.Fatalf("error %q should contain %q and no secret", err.Error(), tt.want)
			}
		})
	}
}

func TestARejectedSendDoesNotJoinAnOrdinaryCall(t *testing.T) {
	inOrdinary := make(chan struct{})
	release := make(chan struct{})
	source := newWriteKeySource("", func(ctx context.Context) (string, error) {
		if KeyRejected(ctx) {
			return "tok_fresh", nil
		}
		close(inOrdinary)
		<-release
		return "tok_cached", nil
	})

	ordinary := make(chan string, 1)
	go func() {
		key, _ := source.resolve(context.Background())
		ordinary <- key
	}()
	<-inOrdinary

	key, err := source.resolve(keyctx.WithRejected(context.Background()))
	if err != nil || key != "tok_fresh" {
		t.Fatalf("a send after a 401 must get its own call while an ordinary one runs, got %q %v", key, err)
	}
	close(release)
	if key := <-ordinary; key != "tok_cached" {
		t.Fatalf("the ordinary call should finish on its own, got %q", key)
	}
}

func TestWriteKeyFuncRetryCarriesTheKeyAsOfTheRetry(t *testing.T) {
	var key atomic.Value
	key.Store("tok_a")
	var first atomic.Bool
	server, snapshot := newAuthRecordingServer(t, func(string) int {
		if first.CompareAndSwap(false, true) {
			// The token rotates while the retry waits.
			key.Store("tok_b")
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	defer server.Close()

	client := newTestClient(t, server.URL+"/", WithWriteKeyFunc(func(context.Context) (string, error) {
		return key.Load().(string), nil
	}))
	defer func() { _ = client.Close() }()
	client.transport.baseDelay = time.Millisecond
	client.transport.jitterFraction = 0

	ctx := context.Background()
	if err := client.Identify(ctx, User{UserID: "u"}); err != nil {
		t.Fatalf("identify: %v", err)
	}
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	records := snapshot()
	if len(records) != 2 || records[0].auth != "Bearer tok_a" || records[1].auth != "Bearer tok_b" {
		t.Fatalf("the retry should carry the key as of the retry, got %#v", records)
	}
}

func TestStaticKeyRetriesUnchanged(t *testing.T) {
	var first atomic.Bool
	server, snapshot := newAuthRecordingServer(t, func(string) int {
		if first.CompareAndSwap(false, true) {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	defer server.Close()
	client := newTestClient(t, server.URL+"/")
	defer func() { _ = client.Close() }()
	client.transport.baseDelay = time.Millisecond

	ctx := context.Background()
	if err := client.Identify(ctx, User{UserID: "u"}); err != nil {
		t.Fatalf("identify: %v", err)
	}
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	records := snapshot()
	if len(records) != 2 || records[0].auth != "Bearer rk_test" || records[1].auth != "Bearer rk_test" {
		t.Fatalf("a static key should be sent on every attempt, got %#v", records)
	}
}
