package raindrop

import (
	"log/slog"
	"net/http"
	"strings"
	"time"
)

type Option func(*config) error

type config struct {
	writeKey             string
	writeKeyFunc         WriteKeyFunc
	endpoint             string
	projectID            string
	localWorkshop        LocalWorkshopConfig
	autoDetectLocal      bool
	debug                bool
	httpClient           *http.Client
	partialFlushInterval time.Duration
	traceFlushInterval   time.Duration
	traceBatchSize       int
	traceQueueSize       int
	serviceName          string
	serviceVersion       string
	libraryName          string
	libraryVersion       string
	logger               *slog.Logger
	retryMaxAttempts     int
	retryBaseDelay       time.Duration
	retryJitterFraction  float64
	maxTextFieldChars    int
	flushTimeout         time.Duration
	appGit               appGitConfig
}

func defaultConfig() config {
	return config{
		endpoint:             DefaultEndpoint,
		localWorkshop:        LocalWorkshopConfig{Inherit: true},
		autoDetectLocal:      true,
		httpClient:           &http.Client{Timeout: 30 * time.Second},
		partialFlushInterval: time.Second,
		traceFlushInterval:   time.Second,
		traceBatchSize:       50,
		traceQueueSize:       5000,
		serviceName:          defaultServiceName,
		serviceVersion:       Version,
		libraryName:          defaultLibraryName,
		libraryVersion:       Version,
		logger:               slog.Default(),
		retryMaxAttempts:     3,
		retryBaseDelay:       time.Second,
		retryJitterFraction:  0.2,
		maxTextFieldChars:    defaultMaxTextFieldChars,
		flushTimeout:         defaultFlushTimeout,
		appGit:               appGitConfig{enabled: true},
	}
}

// WithAppGit configures application Git provenance. The supplied value is
// copied into the client configuration; later caller changes do not affect the
// client. Automatic detection remains enabled unless AutoDetect is false.
func WithAppGit(options AppGitOptions) Option {
	return func(cfg *config) error {
		cfg.appGit = appGitConfig{
			enabled:         true,
			commitSHA:       options.CommitSHA,
			branch:          options.Branch,
			sourceDirectory: options.SourceDirectory,
		}
		if options.CommitDirty != nil {
			value := *options.CommitDirty
			cfg.appGit.commitDirty = &value
		}
		if options.DetectBranch != nil {
			value := *options.DetectBranch
			cfg.appGit.detectBranch = &value
		}
		if options.AutoDetect != nil {
			value := *options.AutoDetect
			cfg.appGit.autoDetect = &value
		}
		return nil
	}
}

// WithAppGitDisabled disables all client-level Git provenance enrichment.
// Explicit canonical properties supplied to events and spans are unchanged.
func WithAppGitDisabled() Option {
	return func(cfg *config) error {
		cfg.appGit = appGitConfig{enabled: false}
		return nil
	}
}

// WithWriteKey sets the Raindrop write key. It replaces any WithWriteKeyFunc.
func WithWriteKey(writeKey string) Option {
	return func(cfg *config) error {
		cfg.writeKey = writeKey
		cfg.writeKeyFunc = nil
		return nil
	}
}

// WithWriteKeyFunc sets a function that returns the write key, called before
// each request, retries included. Use it for short-lived tokens, such as a Vercel Marketplace
// resource token from vercel.IntegrationToken. Concurrent sends share one
// call; the call made after an HTTP 401 runs on its own and can overlap one,
// so the function must be safe for concurrent use. When the function returns
// an error or an empty key, returns a key an
// HTTP header cannot carry, panics, or runs past 10 seconds, that send is
// dropped and a rate-limited warning names the error's type and code, never
// its message. After an HTTP 401 the function is called once more, with
// KeyRejected(ctx) true, and the payload resent if the key changed. The local
// Workshop mirror gets no key from it. It replaces any WithWriteKey; nil is
// ignored.
func WithWriteKeyFunc(fn WriteKeyFunc) Option {
	return func(cfg *config) error {
		if fn == nil {
			return nil
		}
		cfg.writeKeyFunc = fn
		cfg.writeKey = ""
		return nil
	}
}

func WithEndpoint(endpoint string) Option {
	return func(cfg *config) error {
		cfg.endpoint = formatEndpoint(endpoint)
		return nil
	}
}

// WithProjectID scopes all telemetry to a Raindrop project. When set to a
// valid slug, every outbound request carries the X-Raindrop-Project-Id
// header so the ingest boundary routes events to the named project; when
// unset, no header is sent and the backend falls back to the org's default
// project (fully backward compatible). The value is trimmed and validated
// against ^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$ at New(); an invalid value
// is ignored with a warning rather than risking an ingest-time rejection.
func WithProjectID(projectID string) Option {
	return func(cfg *config) error {
		cfg.projectID = projectID
		return nil
	}
}

// WithLocalWorkshopURL pins the local Workshop daemon URL, suppressing env
// vars and the auto-detect probe. Pass an empty string to revert to the
// inherit-from-env default behavior.
func WithLocalWorkshopURL(url string) Option {
	return func(cfg *config) error {
		trimmed := strings.TrimSpace(url)
		if trimmed == "" {
			cfg.localWorkshop = LocalWorkshopConfig{Inherit: true}
			return nil
		}
		cfg.localWorkshop = LocalWorkshopConfig{URL: trimmed}
		return nil
	}
}

// WithDisableLocalWorkshop opts out of the local mirror entirely, even if
// `RAINDROP_LOCAL_DEBUGGER` / `RAINDROP_WORKSHOP` is set or a daemon is
// listening on the default port.
func WithDisableLocalWorkshop() Option {
	return func(cfg *config) error {
		cfg.localWorkshop = LocalWorkshopConfig{Disabled: true}
		return nil
	}
}

func WithDebug(debug bool) Option {
	return func(cfg *config) error {
		cfg.debug = debug
		return nil
	}
}

func WithHTTPClient(httpClient *http.Client) Option {
	return func(cfg *config) error {
		if httpClient != nil {
			cfg.httpClient = httpClient
		}
		return nil
	}
}

func WithPartialFlushInterval(interval time.Duration) Option {
	return func(cfg *config) error {
		if interval > 0 {
			cfg.partialFlushInterval = interval
		}
		return nil
	}
}

func WithTraceFlushInterval(interval time.Duration) Option {
	return func(cfg *config) error {
		if interval > 0 {
			cfg.traceFlushInterval = interval
		}
		return nil
	}
}

func WithTraceBatchSize(size int) Option {
	return func(cfg *config) error {
		if size > 0 {
			cfg.traceBatchSize = size
		}
		return nil
	}
}

func WithTraceQueueSize(size int) Option {
	return func(cfg *config) error {
		if size > 0 {
			cfg.traceQueueSize = size
		}
		return nil
	}
}

func WithServiceName(name string) Option {
	return func(cfg *config) error {
		if name != "" {
			cfg.serviceName = name
		}
		return nil
	}
}

func WithServiceVersion(version string) Option {
	return func(cfg *config) error {
		if version != "" {
			cfg.serviceVersion = version
			cfg.libraryVersion = version
		}
		return nil
	}
}

func WithLibraryVersion(version string) Option {
	return func(cfg *config) error {
		if version != "" {
			cfg.libraryVersion = version
		}
		return nil
	}
}

// WithFlushTimeout sets the one deadline for Flush and Close (CONTRACT
// 1.2.1). Flush returns at it with undelivered payloads still queued for the
// background sender; Close drops whatever is left. Each request's timeout is
// clamped to what remains of it. Defaults to 10s. Non-positive values are
// ignored.
func WithFlushTimeout(timeout time.Duration) Option {
	return func(cfg *config) error {
		if timeout > 0 {
			cfg.flushTimeout = timeout
		}
		return nil
	}
}

// WithCloseTimeout is the former name of WithFlushTimeout: it sets the same
// single deadline for Flush and Close.
func WithCloseTimeout(timeout time.Duration) Option {
	return WithFlushTimeout(timeout)
}

// WithMaxTextFieldChars sets the per-field cap (in bytes of UTF-8 text)
// applied to event input/output, event property and attachment values, and
// serialized tool span content BEFORE serialization, so oversized payloads
// cost the cap — not the payload — on the calling goroutine. Truncated fields end with "...[truncated by
// raindrop]" and never exceed the cap, marker included. Defaults to 1000000.
// Non-positive values are ignored.
func WithMaxTextFieldChars(limit int) Option {
	return func(cfg *config) error {
		if limit > 0 {
			cfg.maxTextFieldChars = limit
		}
		return nil
	}
}

func WithLogger(logger *slog.Logger) Option {
	return func(cfg *config) error {
		if logger != nil {
			cfg.logger = logger
		}
		return nil
	}
}
