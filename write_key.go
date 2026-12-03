package raindrop

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/raindrop-ai/go/internal/keyctx"
)

// WriteKeyFunc returns the write key for one request. The SDK calls it before
// each request, retries included, and keeps nothing it returns, so it suits short-lived tokens that
// the function caches and refreshes itself, such as Vercel Marketplace
// resource tokens from vercel.IntegrationToken. ctx carries the values of the
// send's context (not its cancellation) and ends after 10 seconds. It must be
// safe for concurrent use: a call after an HTTP 401 can overlap another.
type WriteKeyFunc func(ctx context.Context) (string, error)

// KeyRejected reports whether ctx is a WriteKeyFunc call made because ingest
// answered HTTP 401 to the key the function returned before. A function that
// caches keys should return a fresh one.
func KeyRejected(ctx context.Context) bool {
	return keyctx.Rejected(ctx)
}

// writeKeyFuncTimeout is the longest one call to a WriteKeyFunc may take
// before the sends waiting on it give up on it.
const writeKeyFuncTimeout = 10 * time.Second

// knownKeyErrorCodes are the only error codes logged when a WriteKeyFunc
// fails: Vercel's integration token codes. Any other value could be a
// credential.
var knownKeyErrorCodes = map[string]bool{
	"ambiguous_resource":        true,
	"forbidden":                 true,
	"invalid_resource":          true,
	"invalid_role":              true,
	"expired_oidc_token":        true,
	"missing_oidc_token":        true,
	"not_found":                 true,
	"request_failed":            true,
	"resource_oidc_not_enabled": true,
}

// writeKeyError reports that a WriteKeyFunc gave no usable key, so the send
// was dropped without reaching ingest. It is warned about where it happens.
type writeKeyError struct {
	reason string
}

func (e *writeKeyError) Error() string {
	return "raindrop: write key function " + e.reason
}

type keyResult struct {
	key     string
	failure string
}

type keyCall struct {
	done     chan struct{}
	result   keyResult
	rejected bool
}

// writeKeySource is the client's write key: a fixed string, or a function
// called for each send. Concurrent sends share one running call (calls after
// an HTTP 401 share their own); once it returns its answer is not reused, so
// the next send calls the function again.
type writeKeySource struct {
	static  string
	fn      WriteKeyFunc
	timeout time.Duration

	mu      sync.Mutex
	running *keyCall
	// runningRejected is a call made after an HTTP 401 (KeyRejected). It is
	// kept apart so a send that needs a fresh key never joins an ordinary
	// call, which a caching function may answer with the rejected key.
	runningRejected *keyCall
}

func newWriteKeySource(static string, fn WriteKeyFunc) *writeKeySource {
	return &writeKeySource{static: strings.TrimSpace(static), fn: fn, timeout: writeKeyFuncTimeout}
}

func (s *writeKeySource) configured() bool {
	return s != nil && (s.fn != nil || s.static != "")
}

// resolve returns the key for one send. When ctx ends first it returns an
// unsentError, so the payload stays queued; when the function fails it
// returns a *writeKeyError and the payload is dropped.
func (s *writeKeySource) resolve(ctx context.Context) (string, error) {
	if s.fn == nil {
		return s.static, nil
	}
	if err := ctx.Err(); err != nil {
		return "", &unsentError{cause: err}
	}
	call := s.shared(ctx)
	select {
	case <-call.done:
	case <-ctx.Done():
		return "", &unsentError{cause: ctx.Err()}
	}
	if call.result.failure != "" {
		return "", &writeKeyError{reason: call.result.failure}
	}
	return call.result.key, nil
}

func (s *writeKeySource) shared(ctx context.Context) *keyCall {
	rejected := keyctx.Rejected(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	slot := &s.running
	if rejected {
		slot = &s.runningRejected
	}
	if *slot != nil {
		return *slot
	}
	call := &keyCall{done: make(chan struct{}), rejected: rejected}
	*slot = call
	go s.run(ctx, call)
	return call
}

// run calls the function once with the values of the first waiting send's
// context but not its cancellation, so a send that gives up does not fail
// the others waiting on the same call.
func (s *writeKeySource) run(parent context.Context, call *keyCall) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), s.timeout)
	defer cancel()

	answer := make(chan keyResult, 1)
	go func() {
		answer <- callWriteKeyFunc(ctx, s.fn)
	}()
	select {
	case result := <-answer:
		s.release(call)
		call.result = result
		close(call.done)
	case <-ctx.Done():
		call.result = keyResult{failure: fmt.Sprintf("did not return within %s", s.timeout)}
		close(call.done)
		// Hold the slot until the function returns: sends meanwhile join
		// this failed call instead of each starting another stuck one.
		<-answer
		s.release(call)
	}
}

func (s *writeKeySource) release(call *keyCall) {
	s.mu.Lock()
	switch call {
	case s.running:
		s.running = nil
	case s.runningRejected:
		s.runningRejected = nil
	}
	s.mu.Unlock()
}

func callWriteKeyFunc(ctx context.Context, fn WriteKeyFunc) (result keyResult) {
	defer func() {
		if recover() != nil {
			result = keyResult{failure: "panicked"}
		}
	}()
	key, err := fn(ctx)
	if err != nil {
		return keyResult{failure: "returned " + describeKeyError(err)}
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return keyResult{failure: "returned an empty key"}
	}
	if !headerSafe(key) {
		return keyResult{failure: "returned a key with characters an HTTP header cannot carry"}
	}
	return keyResult{key: key}
}

// headerSafe reports whether key is visible ASCII only, so a bad key fails
// here rather than in the HTTP request.
func headerSafe(key string) bool {
	for i := 0; i < len(key); i++ {
		if key[i] < 0x21 || key[i] > 0x7e {
			return false
		}
	}
	return true
}

// describeKeyError names an error by its type, a known error code and its
// HTTP status. Its message can carry anything the function's own requests
// returned, so it is never logged.
func describeKeyError(err error) string {
	label := fmt.Sprintf("an error (%T)", err)
	var coded interface{ ErrorCode() string }
	if errors.As(err, &coded) && knownKeyErrorCodes[coded.ErrorCode()] {
		label += " " + coded.ErrorCode()
	}
	var withStatus interface{ HTTPStatus() int }
	if errors.As(err, &withStatus) {
		if status := withStatus.HTTPStatus(); status >= 100 && status <= 599 {
			label += fmt.Sprintf(" (HTTP %d)", status)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		label += " (deadline exceeded)"
	}
	return label
}
