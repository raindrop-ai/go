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
// Vercel mints the token with the deployment's OIDC token, which a Vercel
// Function receives in each request's x-vercel-oidc-token header. Wrap your
// handler with Middleware, or call ObserveRequest at the top of it, so
// IntegrationToken can use it. Without one, it reads the file named by
// VERCEL_OIDC_TOKEN_FILE, then VERCEL_OIDC_TOKEN (set by `vercel env pull`
// for local development).
package vercel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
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

// TokenError is a failed mint, with Vercel's error code when it gave one.
// Codes include not_found (no resource with that alias or id is connected to
// this project and environment), forbidden (the OIDC token is not a
// deployment's), invalid_resource, invalid_role, ambiguous_resource and
// resource_oidc_not_enabled. request_failed means Vercel gave no code, and
// missing_oidc_token means there was no OIDC token to mint with.
type TokenError struct {
	// Status is the HTTP status, or 0 when no request was made.
	Status  int
	Code    string
	Message string
}

func (e *TokenError) Error() string {
	return fmt.Sprintf("vercel: integration token: %s: %s", e.Code, e.Message)
}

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
// Tokens are cached in memory per resource. Within two minutes of expiry the
// cached token is returned while a new one is minted in the background;
// within one minute the call waits for a new one. Concurrent calls share one
// request, and failures are not cached. ctx bounds only this caller's wait.
func IntegrationToken(ctx context.Context, resource string, opts ...Option) (string, error) {
	return defaultMinter.token(ctx, resource, opts...)
}

// ObserveRequest records the deployment's OIDC token from a Vercel Function
// request, for IntegrationToken to mint with.
func ObserveRequest(r *http.Request) { defaultMinter.observe(r) }

// Middleware calls ObserveRequest for each request before next.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ObserveRequest(r)
		next.ServeHTTP(w, r)
	})
}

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

func (m *minter) observe(r *http.Request) {
	if r == nil {
		return
	}
	token := strings.TrimSpace(r.Header.Get(oidcHeader))
	if token == "" {
		return
	}
	m.mu.Lock()
	m.observed = token
	m.mu.Unlock()
}

func (m *minter) oidcToken() string {
	m.mu.Lock()
	observed := m.observed
	m.mu.Unlock()
	if observed != "" {
		return observed
	}
	if path := os.Getenv("VERCEL_OIDC_TOKEN_FILE"); path != "" {
		if data, err := os.ReadFile(path); err == nil {
			if token := strings.TrimSpace(string(data)); token != "" {
				return token
			}
		}
	}
	return strings.TrimSpace(os.Getenv("VERCEL_OIDC_TOKEN"))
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

	endpoint := m.baseURL + "/integrations/resources/" + url.PathEscape(resource) + "/token"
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

	mint := func(ctx context.Context) (minted, error) {
		bearer := o.vercelToken
		if bearer == "" {
			bearer = m.oidcToken()
		}
		if bearer == "" {
			return minted{}, &TokenError{
				Code:    "missing_oidc_token",
				Message: "no " + oidcHeader + " header seen yet (use vercel.Middleware) and VERCEL_OIDC_TOKEN is unset",
			}
		}
		return m.post(ctx, endpoint, bearer)
	}
	return m.cached(ctx, key, mint)
}

func (m *minter) cached(ctx context.Context, key string, mint func(context.Context) (minted, error)) (string, error) {
	m.mu.Lock()
	if e := m.cache[key]; e != nil {
		select {
		case <-e.done:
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
		result, err := mint(ctx)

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
		return minted{}, fmt.Errorf("vercel: integration token request failed: %w", err)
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
