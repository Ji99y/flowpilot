# Security Audit

FlowPilot's backend went through six independent audit passes. Each pass
re-read the code fresh — no assumptions carried over from prior passes —
which is how passes 4-6 caught issues that earlier passes' own fixes had
introduced or missed. 25 issues found and fixed total.

This document is the consolidated record. For anyone extending this codebase:
read this before touching `server.py`, `agents.py`, or `engine.py` — most of
the non-obvious design decisions here (why ownership is hash-compared, why
rate limiting keys on the API key rather than IP, why two endpoints return
identical 404s instead of 403/404) exist because of a specific finding below.

---

## Pass 1 — Baseline hardening (10 issues)

| # | Severity | Issue | Fix |
|---|---|---|---|
| 1 | Critical | API key stored in `localStorage` (persists across browser restarts, readable by any script on the origin) | Moved to `sessionStorage` — cleared when the tab closes |
| 2 | Critical | CORS used `allow_origins=["*"]` | Explicit allowlist via `ALLOWED_ORIGINS` env var |
| 3 | Critical | No rate limiting on any endpoint | `slowapi` added to all write endpoints |
| 4 | High | API key sent in request body (logged by default in most reverse proxies/APMs) | Moved to `Authorization: Bearer <key>` header |
| 5 | High | Workflow text passed to Qwen with no sanitisation — prompt injection risk | `sanitise_workflow()` strips control chars, rejects oversized input, scans for injection phrases |
| 6 | High | `inputs` dict accepted with no validation — could collide with DAG `output_key`s and silently override agent reasoning | `validate_inputs()` rejects key collisions, caps size, caps key/value length |
| 7 | High | Tool secrets (Mailgun, Slack, GitHub) read directly in the browser | Moved to server-side env vars only, browser sends `{tool, payload}` and never sees credentials |
| 8 | Medium | No length limits on request fields | `Field(max_length=...)` on every Pydantic field |
| 9 | Medium | `run_id` was an 8-character hex string — guessable via brute force | Extended to full 32-char `uuid4().hex` |
| 10 | Low | Raw exception text (`str(e)`) returned in HTTP error responses, leaking internals | Generic `detail=` messages to clients, full detail via `logger.error(..., exc_info=True)` server-side only |

---

## Pass 2 — Verifying the pass 1 fixes didn't break or under-fix anything (8 issues)

This pass exists because security fixes can introduce new bugs. It did.

| # | Severity | Issue | Fix |
|---|---|---|---|
| 1 | Critical | CORS `allow_headers` was restricted to `Content-Type` only — but pass 1's own fix #4 now required `Authorization`, making the entire API unreachable from a browser | Added `Authorization` to `allow_headers` |
| 2 | Critical | `/api/parse`'s `@app.post(...)` decorator was lost during the header-refactor — the route silently stopped being registered (404 on every call) | Decorator restored |
| 3 | High | Frontend `catch` blocks passed `e.message` straight into `toast()`, undoing pass 1 fix #10 on the client side | Generic user-facing message, full error to `console.error()` |
| 4 | High | CORS default included `"null"` as an allowed origin (meant for local `file://` testing) but this also matches sandboxed iframes, which can forge `Origin: null` | Removed from default; must be set explicitly via env var for local testing |
| 5 | High | `dag.nodes.length` used directly inside an `innerHTML` template string — if Qwen ever returned `nodes` as something other than an array, this becomes an injection vector | `Array.isArray()` guard before use |
| 6 | Medium | `/api/human/{run_id}/{node_id}` had no authentication at all | `Authorization` header required |
| 7 | Medium | `/api/stream/{run_id}` and `/api/result/{run_id}` had no authentication | `Authorization` header required (later found to be incomplete — see pass 4) |
| 8 | Low | `/health` exposed `active_runs` count and version string | Reduced to `{"status": "ok"}` |

---

## Pass 3 — Lower-severity hardening (4 issues)

| # | Severity | Issue | Fix |
|---|---|---|---|
| 1 | Medium | `req.tool` (user input) reflected verbatim in the 400 error when an unknown tool name was requested | Generic `"Unknown tool requested"` message |
| 2 | Medium | `HumanDecision.note` field was broadcast to all SSE subscribers of a run, including arbitrary user text | Removed from the SSE payload; stays server-side only |
| 3 | Low | Shared `httpx.AsyncClient` didn't explicitly set `verify` or `follow_redirects`, relying on library defaults | Set explicitly: `verify=True`, `follow_redirects=False` (defends against redirect-based SSRF) |
| 4 | Low | A few `innerHTML` assignments used fully static strings (no injection risk) but were inconsistent with the rest of the codebase's `textContent`-only convention | Converted to safe DOM construction for consistency |

---

## Pass 4 — Authentication was format-only, not identity-bound (1 issue, the most consequential single fix)

**The finding:** `_extract_api_key()` validated that the `Authorization` header
was shaped like `Bearer <non-empty-string>` — but never checked that the
string was the *same* key that started a given run. Combined with pass 2's
fix (which added "an Authorization header is required"), this created a false
sense of security: the auth check looked complete, but `/api/result/{run_id}`
would return another user's full workflow output to *any* caller holding *any*
syntactically valid Bearer token, as long as they knew the run_id.

**Attack scenario:** `run_id` appears in a browser's network tab, a shared
screenshot, or a server log. Anyone who obtains it — without ever knowing the
original API key — can read the complete output of that run.

**Fix:** Runs are now bound to the SHA-256 fingerprint of the key that created
them (`_owner_key: dict[run_id, fingerprint]`). Every read/control endpoint
calls `_verify_run_owner()`, which compares fingerprints and returns an
identical `404 Run not found` whether the run doesn't exist or belongs to
someone else — deliberately not `403`, so the response can't be used to probe
which run_ids are valid.

Verified end-to-end: owner reads their own completed run → `200` with real
data. Different key, same run_id → `404`, zero data, indistinguishable from a
nonexistent run.

---

## Pass 5 — Rate limiting was keyed on the wrong identity (1 issue)

**The finding:** `slowapi`'s default `get_remote_address` keys rate limits on
raw TCP client IP. Two failure modes follow directly from that, both real in
this deployment:

1. Behind Alibaba Cloud's load balancer (the standard production setup), many
   legitimate users share one IP — one heavy user exhausts the shared bucket.
2. An attacker with a single API key can rotate IPs (cheap proxy pools) to get
   a fresh rate-limit bucket per IP, multiplying their effective request rate
   against the same underlying Qwen budget.

**Fix:** `_rate_limit_key()` now buckets on a truncated SHA-256 fingerprint of
the `Authorization` header when present, falling back to IP only for
unauthenticated requests (which get rejected anyway, but still need *some*
bucket to bound flooding). Verified: same key from different simulated
sources shares one bucket; different keys get independent buckets; the raw
key is never present in the bucket identifier.

---

## Pass 6 — Two endpoints had zero rate limiting at all (1 issue)

**The finding:** Every write endpoint had a `@limiter.limit(...)` decorator
except two: `GET /api/stream/{run_id}` and `GET /api/result/{run_id}`. Load
tested directly: 200 requests to `/api/result` completed in 0.25 seconds with
not a single `429` — confirmed zero throttling. `_verify_run_owner` (pass 4)
prevents this from leaking *other people's* data, but does nothing to bound
how many concurrent SSE connections or result polls the *legitimate* caller
can open — each SSE connection holds an open socket and an `asyncio` task on
the server until the run finishes.

**Fix:** Both endpoints now carry `@limiter.limit(...)` using the same
identity-aware key function from pass 5 — `10/minute` for the long-lived
stream endpoint, `60/minute` for the lighter-weight result poll. Verified: both
trigger `429` at exactly their configured threshold; auth and ownership checks
still execute correctly ahead of the rate limit.

---

## Current state

Every endpoint except `/health`:
- Requires `Authorization: Bearer <key>` (format-validated)
- Is rate limited, keyed on the API key's fingerprint
- Is ownership-bound where it reads/controls run state (run-scoped endpoints only)

CORS uses an explicit allowlist. Secrets never reach the browser. User input is
sanitised before reaching Qwen, and Qwen's own output (the generated DAG) is
scanned for injection artefacts before execution. Errors are logged in full
server-side and returned generically to clients.

## Recommendation for further hardening (not yet implemented)

- Replace the in-memory `_owner_key` / `_results` / `_queues` dicts with Redis
  or another shared store before running more than one server process —
  currently state is per-process, which breaks horizontal scaling
- Add structured audit logging (who ran what workflow, when) for compliance
  if this is ever used with real customer data
- Consider verifying the DashScope key against a real `/models` call on first
  use per process, to catch invalid keys before they reach `/api/run`'s
  background task (currently a bad key fails inside the async task with no
  way for the client to see it except via the SSE error event)