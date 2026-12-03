# Raindrop Go SDK

Go SDK for Raindrop AI observability.

## Install

```bash
go get github.com/raindrop-ai/go
```

Source code and releases live in this repository: [github.com/raindrop-ai/go](https://github.com/raindrop-ai/go).

## Payload size limits

As of `v0.1.4`, text fields (event input/output, event property and
attachment values, tool span I/O, stringified span properties) are capped at
**1,000,000 bytes per field by default** and
truncated with a `...[truncated by raindrop]` marker. The cap is enforced
before serialization, so oversized payloads cost the cap — not the payload —
on your calling goroutine, and large events land truncated instead of being
rejected at the ingest size limit. Tune it via:

```go
client, err := raindrop.New(
	raindrop.WithWriteKey("rk_..."),
	raindrop.WithMaxTextFieldChars(250_000),
)
```

All outbound HTTP carries finite deadlines — even when a custom
`WithHTTPClient` has no `Timeout` — and `Flush()` and `Close()` share one
deadline (`WithFlushTimeout`, default 10s) so a dead network can never wedge
your process exit.

## Quick Start: Interaction API

The Go SDK follows the same core manual workflow as the TypeScript SDK:

1. `Begin()` to create an interaction and log the initial input
2. update it with `SetProperty`, `SetProperties`, `SetInput`, or `AddAttachments`
3. `Finish()` with the final output

```go
package main

import (
	"context"
	"log"

	raindrop "github.com/raindrop-ai/go"
)

func main() {
	client, err := raindrop.New(
		raindrop.WithWriteKey("rk_..."),
		raindrop.WithEndpoint("https://api.raindrop.ai/v1/"),
		raindrop.WithDebug(true),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	eventID := "evt_123"

	interaction := client.Begin(ctx, raindrop.BeginOptions{
		EventID: eventID,
		UserID:  "user-123",
		Event:   "chat_message",
		Input:   "Can you suggest a calm Saturday morning in San Francisco?",
		Model:   "gpt-4o",
		ConvoID: "conv-123",
	})

	_ = interaction.SetProperty("stage", "planning")
	_ = interaction.SetInput("Can you suggest a calm Saturday morning near Dolores Park?")
	_ = interaction.AddAttachments([]raindrop.Attachment{{
		Type:  "text",
		Role:  "output",
		Name:  "summary",
		Value: "The user wants coffee, a short walk, and a low-key pace.",
	}})

	_ = interaction.Finish(raindrop.FinishOptions{
		Output: "Coffee near Valencia, then a relaxed walk through Dolores Park.",
	})
}
```

### Updating An Interaction

```go
_ = interaction.SetProperty("stage", "retrieving")
_ = interaction.SetProperties(map[string]any{
	"surface": "chat",
	"region":  "us-west",
})
_ = interaction.SetInput("Can you make it a little more local?")
_ = interaction.AddAttachments([]raindrop.Attachment{{
	Type:  "text",
	Role:  "input",
	Name:  "preferences",
	Value: "Prefers coffee, a quiet walk, and no museum stops.",
}})
```

### Resuming An Interaction

`Resume()` continues an event begun elsewhere (another process, a queue worker, a later request) using only its id. Later `Patch` and `Finish` calls are sent even without a user id and carry only the fields they supply, so ingest keeps the user, conversation, name and start time it already stored. Pass `ResumeOptions` to attach identity you know. `ResumeInteraction(id)` returns the open interaction when it was begun in this process, and otherwise behaves like `Resume` with no options.

```go
resumed := client.Resume("evt_123", raindrop.ResumeOptions{})
_ = resumed.SetProperty("stage", "follow-up")
_ = resumed.Finish(raindrop.FinishOptions{
	Output: "Here is a shorter version of that itinerary.",
})
```

### Detached Sub-Agents

A detached sub-agent runs as its own event, possibly in another process. The launcher records the dispatch and passes the returned headers to the child; the child opens its own event from them, and every span it records links back to the launcher.

```go
dispatch := interaction.Subagent(raindrop.SubagentOptions{
	Name:  "researcher",
	Input: "find sources on topic X",
})
// Send dispatch.ChildEventID and dispatch.Headers with the job.

// In the worker:
run := client.ResumeSubagent(ctx, headers, raindrop.ResumeSubagentOptions{})
_ = run.Finish(raindrop.FinishOptions{Output: "Found 3 sources."})
```

## Single-Shot Tracking

```go
_ = client.TrackAI(ctx, raindrop.AIEvent{
	UserID:  "user-123",
	Event:   "chat_message",
	Input:   "What is a calm Saturday morning plan in San Francisco?",
	Output:  "Coffee near Valencia, then a relaxed walk through Dolores Park.",
	Model:   "gpt-4o",
	ConvoID: "conv-123",
	Properties: map[string]any{
		"ai.usage.prompt_tokens":     10,
		"ai.usage.completion_tokens": 5,
	},
})
```

`TrackAI()` and `TrackEvent()` only queue the event: they never do network I/O on the calling goroutine. Events are sent in batches by a background goroutine, or by `Flush()` / `Close()`. An event without a `UserID` is not sent and is logged as a warning.

Use `TrackEvent()` for non-AI events:

```go
_ = client.TrackEvent(ctx, raindrop.Event{
	UserID: "user-123",
	Event:  "session_started",
	Properties: map[string]any{
		"entrypoint": "dashboard",
	},
})
```

## Tool Spans

```go
tool := interaction.StartToolSpan("weather_lookup", raindrop.ToolOptions{
	Input: map[string]any{"location": "San Francisco"},
})
tool.SetOutput(map[string]any{"forecast": "sunny"})
tool.End()

_, _ = raindrop.WithTool(interaction, "coffee_search", raindrop.ToolOptions{
	Input: map[string]any{"query": "best coffee near Dolores Park"},
}, func() (map[string]any, error) {
	return map[string]any{"winner": "Ritual Coffee Roasters"}, nil
})
```

Record a tool call after the fact with `TrackTool`: give `StartTime` plus `Duration` or `EndTime` (`EndTime` wins when both are set). `ParentContext` places the span under a span another process saved (W3C ids, lowercase hex):

```go
interaction.TrackTool(raindrop.TrackToolOptions{
	Name:      "web_search",
	StartTime: startedAt,
	Duration:  1500 * time.Millisecond,
	ParentContext: &raindrop.SpanContext{
		TraceID: savedTraceID,
		SpanID:  savedSpanID,
	},
})
```

## Generic Spans

```go
_ = interaction.WithSpan(raindrop.SpanOptions{
	Name:       "llm_turn",
	Properties: map[string]any{"provider": "openai"},
}, func(ctx context.Context, span *raindrop.Span) error {
	if span != nil {
		span.SetAttributes(raindrop.StringAttr("ai.model.id", "gpt-4o"))
	}
	_ = ctx
	return nil
})
```

## Signals, Users, And Traces

```go
_ = client.TrackSignal(ctx, raindrop.Signal{
	EventID:   "evt_123",
	Name:      "thumbs_up",
	Type:      "feedback",
	Sentiment: "POSITIVE",
})

_ = client.Identify(ctx, raindrop.User{
	UserID: "user-123",
	Traits: map[string]any{"plan": "paid"},
})

span := client.StartSpan(ctx, raindrop.SpanOptions{
	Name:    "llm_call",
	EventID: "evt_123",
})
defer span.End()
span.SetAttributes(raindrop.StringAttr("ai.model.id", "gpt-4o"))
```

## Standalone Tracer

```go
tracer := client.Tracer(map[string]any{"job_id": "batch-123"})

_ = tracer.WithSpan(raindrop.SpanOptions{
	Name:       "offline_enrichment",
	Properties: map[string]any{"step": "embed"},
}, func(ctx context.Context, span *raindrop.Span) error {
	if span != nil {
		span.SetAttributes(raindrop.StringAttr("job.kind", "offline"))
	}
	_ = ctx
	return nil
})

tracer.TrackTool(raindrop.TrackToolOptions{
	Name:       "vector_lookup",
	Input:      map[string]any{"query": "mission coffee"},
	Output:     map[string]any{"winner": "Ritual Coffee Roasters"},
	Properties: map[string]any{"step": "retrieve"},
})
```

## Options

- `WithWriteKey(string)`: Sets the Raindrop write key. When empty and no local Workshop URL resolves, the client becomes a no-op.
- `WithWriteKeyFunc(WriteKeyFunc)`: Sets a function that returns the write key, called before each request, retries included. Use it for short-lived tokens such as Vercel Marketplace resource tokens (see [On Vercel](#on-vercel)). Concurrent sends share one call; the call after an HTTP 401 runs on its own and can overlap one, so the function must be safe for concurrent use (`vercel.IntegrationToken` is). The function gets the values of the send's context. If it returns an error, an empty key or a key an HTTP header cannot carry, panics, or takes longer than 10s, that send is dropped and a rate-limited warning names the error's type and code, never its message. After an HTTP 401 the function is called once more with `raindrop.KeyRejected(ctx)` true, and the payload is resent if the key changed. The local Workshop mirror gets no key from it. It replaces any `WithWriteKey`.
- `WithEndpoint(string)`: Overrides the base API endpoint. Defaults to `https://api.raindrop.ai/v1/`.
- `WithProjectID(string)`: Scopes telemetry to a Raindrop project by attaching the `X-Raindrop-Project-Id` header to every outbound request. The value is trimmed and validated against `^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`. When unset, no header is sent and the backend routes events to the org's default project; an invalid value is ignored with a logged warning (no header is sent) so a misconfiguration never breaks ingestion.
- `WithLocalWorkshopURL(string)`: Pins the local Workshop daemon URL, suppressing env vars and the auto-detect probe. Pass an empty string to revert to inherit-from-env behavior.
- `WithDisableLocalWorkshop()`: Opts out of the local mirror entirely, even if `RAINDROP_LOCAL_DEBUGGER` / `RAINDROP_WORKSHOP` is set or a daemon is listening on the default port.
- `WithDebug(bool)`: Enables debug logging.
- `WithHTTPClient(*http.Client)`: Uses a custom HTTP client.
- `WithPartialFlushInterval(time.Duration)`: Sets the periodic pending-event flush interval. Defaults to `1s`.
- `WithTraceFlushInterval(time.Duration)`: Sets the trace batch flush interval. Defaults to `1s`.
- `WithTraceBatchSize(int)`: Sets the maximum spans per trace request. Defaults to `50`.
- `WithTraceQueueSize(int)`: Sets the maximum queued spans before oldest spans are dropped. Defaults to `5000`.
- `WithServiceName(string)`: Overrides the OTLP service name. Defaults to `raindrop.go-sdk`.
- `WithServiceVersion(string)`: Overrides the OTLP service version and default library version.
- `WithLibraryVersion(string)`: Overrides the `$context.library.version` event metadata.
- `WithMaxTextFieldChars(int)`: Sets the per-field byte cap applied to event input/output, event property and attachment values, and serialized tool span content before serialization. Defaults to `1000000`. Non-positive values are ignored.
- `WithFlushTimeout(time.Duration)`: Sets the one deadline for `Flush()` and `Close()`, which each request's timeout is clamped to. Defaults to `10s`. Non-positive values are ignored.
- `WithCloseTimeout(time.Duration)`: The former name of `WithFlushTimeout`; sets the same deadline.
- `WithLogger(*slog.Logger)`: Uses a custom structured logger.
- `WithAppGit(AppGitOptions)`: Configures application Git provenance and automatic discovery.
- `WithAppGitDisabled()`: Disables client-level Git provenance enrichment.

## On Vercel

When Raindrop is installed from the Vercel Marketplace, a Go function on Vercel
can authenticate with a short-lived resource token instead of a long-lived write
key. The `vercel` package mints one for the Raindrop resource connected to the
project, like `getIntegrationToken` from `@vercel/integrations`:

```go
// api/chat.go
package handler

import (
	"context"
	"net/http"

	raindrop "github.com/raindrop-ai/go"
	"github.com/raindrop-ai/go/vercel"
)

var client, _ = raindrop.New(raindrop.WithWriteKeyFunc(func(ctx context.Context) (string, error) {
	return vercel.IntegrationToken(ctx, "raindrop")
}))

func Handler(w http.ResponseWriter, r *http.Request) {
	r = vercel.ObserveRequest(r)
	_ = client.TrackAI(r.Context(), raindrop.AIEvent{UserID: "user-123", Input: "hi", Output: "hello"})
	_ = client.Flush(r.Context())
}
```

Vercel mints the token with the deployment's OIDC token, which a function
receives in each request's `x-vercel-oidc-token` header: call
`r = vercel.ObserveRequest(r)` at the top of the handler (or wrap it with
`vercel.Middleware`) and flush with `r.Context()`. `IntegrationToken` looks for
the OIDC token on the context first, then in the file `VERCEL_OIDC_TOKEN_FILE`
names, then in `VERCEL_OIDC_TOKEN` (set by `vercel env pull` for local
development), and last uses the newest one `ObserveRequest` saw, for sends
outside a request. Tokens are cached in memory and refreshed before they expire;
after an HTTP 401 a new one is minted. Failures return a `*vercel.TokenError`
with Vercel's error code, such as `not_found` when no Raindrop resource is
connected to the project and environment.

## Application Git provenance

The SDK adds the application executable's Git commit to events and OTLP spans
when it can identify it safely. It reports `raindrop.app.commit_sha` and, when
known, `raindrop.app.commit_dirty`. Automatic branch reporting is off by
default; opt in with `DetectBranch`.

```go
detectBranch := true
client, err := raindrop.New(
	raindrop.WithWriteKey("rk_..."),
	raindrop.WithAppGit(raindrop.AppGitOptions{
		DetectBranch: &detectBranch,
	}),
)
```

Explicit `raindrop.app.commit_sha`, `raindrop.app.commit_dirty`, or
`raindrop.app.branch` values in event properties, span properties, or span
attributes always win, including empty or otherwise invalid values.
Configuration values take priority over `RAINDROP_COMMIT_SHA`,
`RAINDROP_COMMIT_DIRTY`, and
`RAINDROP_BRANCH`; those explicit sources take priority over Go main-executable
build information, Vercel deployment metadata, local Git, and provider-marked
CI metadata, in that order. Vercel is accepted only when `VERCEL=1` or `true`;
GitHub, GitLab, CircleCI, and Buildkite values likewise require their provider
marker. Ambiguous unmarked variables such as `GIT_COMMIT` are ignored. The SDK
never uses its own package revision as the application revision.

An explicit `AppGitOptions.SourceDirectory` or
`RAINDROP_GIT_SOURCE_DIRECTORY` selects the authoritative application checkout.
After explicit commit/configuration/environment values, discovery uses only
that checkout; ambient executable, deployment, and CI identity is ignored. If
the selected directory cannot provide a commit, automatic identity remains
unknown rather than falling back to the observer environment.

Use `WithAppGitDisabled()` to opt out. When the client option is omitted,
`RAINDROP_GIT_AUTO_DETECT=false` disables only automatic build/local/CI
discovery, while keeping explicit properties, client configuration, and
Raindrop environment values. An explicit client `AutoDetect` value takes
priority over that environment default. Set
`RAINDROP_GIT_SOURCE_DIRECTORY` to select the application source directory and
`RAINDROP_GIT_DETECT_BRANCH=true` to opt into automatic branch collection.
Local Git discovery runs once per client in a bounded background task; telemetry
The source directory is made absolute when the client is created. Revision and
status are read independently: a known commit is retained if status is
unavailable, while dirty and branch remain unknown. A complete status includes
both tracked changes and untracked files; incomplete or truncated status never
reports a false clean state. Git subprocesses receive a copied environment with
repository selectors such as `GIT_DIR`, `GIT_WORK_TREE`, object/index/common-dir
overrides, namespaces, and environment-injected Git config removed. This keeps
the configured application source authoritative without changing the host
process environment.

## Routing To A Project

By default, telemetry lands in your org's `default` project. Pass
`WithProjectID` to route every event, signal, identify call, and trace to a
named project instead:

```go
client, err := raindrop.New(
	raindrop.WithWriteKey("rk_..."),
	raindrop.WithProjectID("checkout-bot"),
)
```

When set to a valid slug, the `X-Raindrop-Project-Id` header is attached to
every outbound request (including the local Workshop mirror). When unset, no
header is sent and the backend falls back to the default project, so existing
callers are unaffected. The slug is trimmed and validated against
`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`; an invalid value is ignored with a
logged warning and no header is sent, so a misconfigured project ID can never
break telemetry shipping.

## Local Workshop Mirror

When a local Workshop daemon URL resolves, every cloud-bound POST is also mirrored to the local URL so events show up in a local Workshop instance during development.

Resolution precedence (highest priority first):

1. `WithLocalWorkshopURL(url)` option
2. `WithDisableLocalWorkshop()` option (suppresses env + probe)
3. `RAINDROP_LOCAL_DEBUGGER` env var (URL)
4. `RAINDROP_WORKSHOP` env var (URL or boolean: `1`/`true`/`yes`/`on` enables the default URL; `0`/`false`/`no`/`off` disables)
5. TCP probe of `127.0.0.1:5899` with a 100ms timeout (one-time, at `New()`)
6. None of the above &rarr; local mirror disabled

The local POST uses a 2s timeout, no retries, and errors are logged at `debug` level only so a slow or broken local daemon never affects the cloud path. When `WithWriteKey` is empty but a local URL resolves, the client ships to the local mirror only.

## Behavior

- `TrackAI()`, `TrackEvent()`, `TrackSignal()` and `Identify()` queue their payload and return immediately. Complete events are sent in batches to `/events/track`, signals to `/signals/track`, and identify calls to `/users/identify`.
- `Begin()`/`Patch()`/`Finish()` events are sent to `/events/track_partial`. Every request for an event carries its start time: the `Timestamp` passed to `Begin()`, else the time `Begin()` was called. A later timestamp only replaces it when earlier.
- Finalized events always send `is_pending=false`.
- `Flush()` returns once everything queued before it, including sends already in progress, was handed to the API, bounded by `WithFlushTimeout` when the context has no deadline. When the deadline passes first, payloads that were not sent yet, or were waiting on a retry or `Retry-After`, stay queued for the background sender; a request cut off mid-flight is dropped, since it may already have reached the API.
- `Close()` does the same under the same deadline, stops the background goroutines, and drops whatever is still unsent when the deadline passes.
- When either returns with something undelivered, it logs a warning and returns an error wrapping `raindrop.ErrUndelivered`. The error is safe to ignore: log it if you like, but don't treat it as a failure of your own work. A payload the API rejected permanently was delivered, so it isn't reported there.
- 408, 429 and 5xx responses are retried, waiting at least the `Retry-After` the server sends (capped at 30s); a 429 or 503 with `Retry-After` pauses every send to the API for that time. Any other 4xx is a permanent rejection: the payload is dropped with a warning and never retried.
- When the API accepts a request but lists `rejected` items or `warnings` in its response, they are logged as warnings.
- Traces are sent as OTLP JSON to `/traces`.
- When `WithProjectID` is set to a valid slug, every outbound request carries the `X-Raindrop-Project-Id` header; otherwise the header is omitted.
- `Begin()`/`Finish()` is the recommended flow for new code.
- Warnings (dropped payloads, events without a user, empty or repeated finishes) are logged at `Warn` through the configured logger, rate-limited, regardless of `WithDebug`.
- Empty `writeKey` with no local Workshop URL resolved disables all shipping without raising errors.

## Versioning

This repository uses normal Go module tagging:

```bash
git tag v0.1.0
git push origin v0.1.0
```

That tag format matches the module path `github.com/raindrop-ai/go`.
