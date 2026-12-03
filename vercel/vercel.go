// Package vercel gets Vercel Marketplace resource tokens, the Go counterpart
// of getIntegrationToken from the @vercel/integrations npm package.
//
// A resource token is short-lived and authenticates this deployment to the
// Raindrop resource connected to its project, without a long-lived write key:
//
//	client, err := raindrop.New(raindrop.WithWriteKeyFunc(func(ctx context.Context) (string, error) {
//		return vercel.IntegrationToken(ctx, "raindrop")
//	}))
//
// Vercel mints the token with the deployment's OIDC token. A Vercel Function
// receives it in each request's x-vercel-oidc-token header: wrap the handler
// with Middleware, or call ObserveRequest at its top, and flush with the
// request's context. IntegrationToken looks for the OIDC token on ctx first,
// then in the file named by VERCEL_OIDC_TOKEN_FILE (read on every mint), then
// in VERCEL_OIDC_TOKEN (set by `vercel env pull` for local development), and
// last uses the newest one ObserveRequest saw, for sends outside a request.
package vercel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/raindrop-ai/go/internal/keyctx"
)

const (
	apiBaseURL = "https://api.vercel.com/v1"
	userAgent  = "raindrop-go-vercel"

	// refreshBeforeExpiry: a token this close to expiry is not handed out;
	// the caller waits for a new one.
	refreshBeforeExpiry = time.Minute
	// backgroundRefreshBeforeExpiry: a token this close to expiry is still
	// handed out while a new one is minted in the background.
	backgroundRefreshBeforeExpiry = 2 * refreshBeforeExpiry
	// mintTimeout bounds one mint request, which runs detached from any one
	// caller so a caller that gives up does not fail the others waiting on it.
	mintTimeout     = 30 * time.Second
	maxResponseSize = 1 << 20

	oidcHeader = "x-vercel-oidc-token"
)

// TokenError is a failed mint. Code is Vercel's error code when it gave one:
// not_found (no resource with that alias or id is connected to this project
// and environment), forbidden (the OIDC token is not a deployment's),
// invalid_resource, invalid_role, ambiguous_resource or
// resource_oidc_not_enabled. request_failed means Vercel gave no code or the
// request itself failed (Err is set then). missing_oidc_token and
// expired_oidc_token mean there was no usable OIDC token to mint with.
type TokenError struct {
	// Status is the HTTP status, or 0 when there was no answer.
	Status  int
	Code    string
	Message string
	// Err is the transport error when the request got no answer.
	Err error
}

func (e *TokenError) Error() string {
	msg := fmt.Sprintf("vercel: integration token: %s: %s", e.Code, e.Message)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *TokenError) Unwrap() error { return e.Err }

// ErrorCode returns Code.
func (e *TokenError) ErrorCode() string { return e.Code }

// HTTPStatus returns Status.
func (e *TokenError) HTTPStatus() int { return e.Status }

// Option configures one IntegrationToken call.
type Option func(*options)

type options struct {
	role        string
	teamID      string
	vercelToken string
}

// WithRole asks for a token for one of the resource's roles.
func WithRole(role string) Option { return func(o *options) { o.role = role } }

// WithTeamID sets the team the resource belongs to.
func WithTeamID(teamID string) Option { return func(o *options) { o.teamID = teamID } }

// WithVercelToken mints with this token instead of the deployment's OIDC
// token. Tokens are cached per value.
func WithVercelToken(token string) Option {
	return func(o *options) { o.vercelToken = token }
}

// IntegrationToken returns a short-lived token for the integration resource
// connected to this project and environment. resource is the product's alias,
// such as "raindrop", alias/PREFIX for a connection with an environment
// variable prefix, or a resource id.
//
// Tokens are cached in memory per resource, role, team and WithVercelToken
// value. Within two minutes of expiry the cached token is returned while a
// new one is minted in the background; within one minute the call waits for
// a new one. Concurrent calls share one request, and failures are not
// cached. When ctx says the previous token was rejected (raindrop.KeyRejected),
// a new one is minted. ctx bounds only this caller's wait.
func IntegrationToken(ctx context.Context, resource string, opts ...Option) (string, error) {
	return defaultMinter.token(ctx, resource, opts...)
}

// ObserveRequest returns r with the deployment's OIDC token from its
// x-vercel-oidc-token header on its context, and remembers the token for
// mints outside a request. Pass the returned request's context to the
// client's sends and Flush:
//
//	r = vercel.ObserveRequest(r)
func ObserveRequest(r *http.Request) *http.Request { return defaultMinter.observe(r) }

// Middleware calls ObserveRequest for each request before next.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, ObserveRequest(r))
	})
}

type oidcKey struct{}

var defaultMinter = newMinter(apiBaseURL, &http.Client{Timeout: mintTimeout})

type minted struct {
	token     string
	expiresIn time.Duration
}

type entry struct {
	done       chan struct{}
	token      string
	err        error
	expiresAt  time.Time
	refreshing bool
}

type minter struct {
	baseURL string
	client  *http.Client
	now     func() time.Time

	mu       sync.Mutex
	cache    map[string]*entry
	observed string
}

func newMinter(baseURL string, client *http.Client) *minter {
	return &minter{baseURL: baseURL, client: client, now: time.Now, cache: make(map[string]*entry)}
}

func (m *minter) observe(r *http.Request) *http.Request {
	if r == nil {
		return nil
	}
	token := strings.TrimSpace(r.Header.Get(oidcHeader))
	if token == "" {
		return r
	}
	m.mu.Lock()
	m.observed = token
	m.mu.Unlock()
	return r.WithContext(context.WithValue(r.Context(), oidcKey{}, token))
}

// oidcToken finds the token to mint with, in the order the package doc gives.
func (m *minter) oidcToken(ctx context.Context) (string, error) {
	if token, _ := ctx.Value(oidcKey{}).(string); token != "" {
		return token, nil
	}
	if path := os.Getenv("VERCEL_OIDC_TOKEN_FILE"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", &TokenError{Code: "missing_oidc_token", Message: "cannot read the file VERCEL_OIDC_TOKEN_FILE names", Err: err}
		}
		token := strings.TrimSpace(string(data))
		if token == "" {
			return "", &TokenError{Code: "missing_oidc_token", Message: "the file VERCEL_OIDC_TOKEN_FILE names is empty"}
		}
		return m.unexpired(token)
	}
	if token := strings.TrimSpace(os.Getenv("VERCEL_OIDC_TOKEN")); token != "" {
		return m.unexpired(token)
	}
	m.mu.Lock()
	observed := m.observed
	m.mu.Unlock()
	if observed != "" {
		return m.unexpired(observed)
	}
	return "", &TokenError{
		Code:    "missing_oidc_token",
		Message: "no " + oidcHeader + " header on ctx or seen by ObserveRequest, and VERCEL_OIDC_TOKEN is unset",
	}
}

// unexpired returns token unless its exp claim has passed. A token whose
// claims can't be read is passed on for Vercel to judge.
func (m *minter) unexpired(token string) (string, error) {
	if exp, ok := expiry(token); ok && !m.now().Before(exp) {
		return "", &TokenError{Code: "expired_oidc_token", Message: "the OIDC token has expired"}
	}
	return token, nil
}

func expiry(token string) (time.Time, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		Exp float64 `json:"exp"`
	}
	if json.Unmarshal(payload, &claims) != nil || claims.Exp <= 0 {
		return time.Time{}, false
	}
	return time.Unix(int64(claims.Exp), 0), true
}

func (m *minter) token(ctx context.Context, resource string, opts ...Option) (string, error) {
	if resource == "" {
		return "", &TokenError{Code: "invalid_resource", Message: "resource is required"}
	}
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	endpoint := m.baseURL + "/integrations/resources/" + encodeURIComponent(resource) + "/token"
	query := url.Values{}
	if o.role != "" {
		query.Set("role", o.role)
	}
	if o.teamID != "" {
		query.Set("teamId", o.teamID)
	}
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	key := endpoint
	if o.vercelToken != "" {
		key += " " + o.vercelToken
	}

	// The caller's ctx is read for its OIDC token only; the mint itself runs
	// detached from it.
	callerCtx := ctx
	mint := func(ctx context.Context) (minted, error) {
		bearer := o.vercelToken
		if bearer == "" {
			var err error
			if bearer, err = m.oidcToken(callerCtx); err != nil {
				return minted{}, err
			}
		}
		return m.post(ctx, endpoint, bearer)
	}
	return m.cached(ctx, key, keyctx.Rejected(ctx), mint)
}

func (m *minter) cached(ctx context.Context, key string, rejected bool, mint func(context.Context) (minted, error)) (string, error) {
	m.mu.Lock()
	if e := m.cache[key]; e != nil {
		select {
		case <-e.done:
			if rejected {
				break
			}
			remaining := e.expiresAt.Sub(m.now())
			if remaining > backgroundRefreshBeforeExpiry {
				m.mu.Unlock()
				return e.token, nil
			}
			if remaining > refreshBeforeExpiry {
				if !e.refreshing {
					e.refreshing = true
					m.start(key, mint, e)
				}
				m.mu.Unlock()
				return e.token, nil
			}
		default:
			m.mu.Unlock()
			return wait(ctx, e)
		}
	}
	e := m.start(key, mint, nil)
	m.mu.Unlock()
	return wait(ctx, e)
}

// start mints in the background. Called with m.mu held. A first mint (no
// previous) is cached right away so concurrent callers share it; a background
// refresh replaces previous only once it succeeds.
func (m *minter) start(key string, mint func(context.Context) (minted, error), previous *entry) *entry {
	e := &entry{done: make(chan struct{})}
	if previous == nil {
		m.cache[key] = e
	}
	requestedAt := m.now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), mintTimeout)
		defer cancel()
		result, err := safeMint(ctx, mint)

		m.mu.Lock()
		defer m.mu.Unlock()
		if err != nil {
			e.err = err
			if previous != nil {
				previous.refreshing = false
			} else if m.cache[key] == e {
				delete(m.cache, key)
			}
		} else {
			e.token = result.token
			e.expiresAt = requestedAt.Add(result.expiresIn)
			if previous != nil && m.cache[key] == previous {
				m.cache[key] = e
			}
		}
		close(e.done)
	}()
	return e
}

// safeMint turns a panic into an error, so waiting callers and a background
// refresh are never left hanging. The panic value is not kept.
func safeMint(ctx context.Context, mint func(context.Context) (minted, error)) (result minted, err error) {
	defer func() {
		if recover() != nil {
			result, err = minted{}, &TokenError{Code: "request_failed", Message: "minting panicked"}
		}
	}()
	return mint(ctx)
}

func wait(ctx context.Context, e *entry) (string, error) {
	select {
	case <-e.done:
		return e.token, e.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (m *minter) post(ctx context.Context, endpoint, bearer string) (minted, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return minted{}, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)

	resp, err := m.client.Do(req)
	if err != nil {
		return minted{}, &TokenError{Code: "request_failed", Message: "the request got no answer", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseSize))

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return minted{}, tokenError(resp.StatusCode, body)
	}
	var parsed struct {
		Token     string  `json:"token"`
		ExpiresIn float64 `json:"expiresIn"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil || parsed.Token == "" {
		return minted{}, &TokenError{
			Status:  resp.StatusCode,
			Code:    "request_failed",
			Message: "the response carried no token",
		}
	}
	// No usable lifetime: the token is returned but not reused.
	expiresIn := time.Duration(0)
	if parsed.ExpiresIn > 0 {
		expiresIn = time.Duration(parsed.ExpiresIn * float64(time.Second))
	}
	return minted{token: parsed.Token, expiresIn: expiresIn}, nil
}

func tokenError(status int, body []byte) *TokenError {
	fallback := fmt.Sprintf("Integration token request failed with %d %s", status, http.StatusText(status))
	var parsed struct {
		Error *struct {
			Code    any `json:"code"`
			Message any `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &parsed) == nil && parsed.Error != nil {
		code, _ := parsed.Error.Code.(string)
		message, _ := parsed.Error.Message.(string)
		if code == "" {
			code = "request_failed"
		}
		if message == "" {
			message = fallback
		}
		return &TokenError{Status: status, Code: code, Message: message}
	}
	return &TokenError{Status: status, Code: "request_failed", Message: fallback}
}

// encodeURIComponent escapes s the way JavaScript's encodeURIComponent does,
// so a resource maps to the same URL as in @vercel/integrations.
func encodeURIComponent(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') || strings.IndexByte("-_.!~*'()", c) >= 0 {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&15])
	}
	return b.String()
}
