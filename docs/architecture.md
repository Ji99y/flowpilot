# FlowPilot — Architecture

## Overview

FlowPilot is a multi-agent workflow automation system. The user describes a
business process in plain English. Four agents collaborate to turn that
description into a live, executing pipeline with parallel steps, confidence
gates, and human approval checkpoints.

---

## System diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Browser (index.html)                         │
│                                                                     │
│  ┌─────────────┐  ┌──────────────┐  ┌──────────┐  ┌────────────┐  │
│  │  Workflow   │  │  Live node   │  │ History  │  │  Baseline  │  │
│  │  input +   │  │  graph (DAG  │  │  modal   │  │ comparison │  │
│  │  settings  │  │  canvas)     │  │          │  │  modal     │  │
│  └──────┬──────┘  └──────▲───── ┘  └──────────┘  └────────────┘  │
│         │                │ SSE events (node_start/done/hitl)       │
└─────────┼────────────────┼─────────────────────────────────────────┘
          │ HTTPS          │
          │ Authorization: Bearer <key>
          ▼                │
┌─────────────────────────────────────────────────────────────────────┐
│                 FastAPI Backend (Alibaba Cloud ECS)                 │
│                                                                     │
│  Rate limiting (slowapi, identity-aware — keyed on API key hash)   │
│  Auth (_extract_api_key + _verify_run_owner on all endpoints)       │
│                                                                     │
│  POST /api/run ──────────────────────────────────────────────────┐ │
│  GET  /api/stream/{run_id} ──────────────── SSE event queue ◄──┐ │ │
│  GET  /api/result/{run_id}                                      │ │ │
│  POST /api/human/{run_id}/{node_id} ── HITL decision injection  │ │ │
│  POST /api/parse  (preview only)                                │ │ │
│  POST /api/tool   (email / Slack / GitHub, secrets from env)    │ │ │
│  GET  /health                                                   │ │ │
│                                                                 │ │ │
│  ┌──────────────────────────────────────────────────────────┐  │ │ │
│  │                     Pipeline                             │  │ │ │
│  │                                                          │  │ │ │
│  │  ArchitectAgent                                          │  │ │ │
│  │  (qwen-plus, temp 0.1)                                   │  │ │ │
│  │  NL description ──► DAG JSON                            │  │ │ │
│  │       │                                                  │  │ │ │
│  │       ▼                                                  │  │ │ │
│  │  PlannerAgent                                            │  │ │ │
│  │  (pure Python, no API call)                              │  │ │ │
│  │  Validates: cycles, missing deps, injection URLs         │  │ │ │
│  │  Enriches:  token estimates, retry counts, cost          │  │ │ │
│  │  Computes:  parallel execution groups                    │  │ │ │
│  │       │                                                  │  │ │ │
│  │       ▼                                                  │  │ │ │
│  │  DAGEngine (asyncio topological scheduler)               │  │ │ │
│  │                                                          │  │ │ │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌──────────┐  │  │ │ │
│  │  │ node A  │  │ node B  │  │ node C  │  │  node D  │  │  │ │ │
│  │  │web_srch │  │qwn_rsn  │  │qwn_cmp  │  │ tool_call│  │  │ │ │
│  │  │parallel ├─►│depends  │  │depends  │  │ hitl gate│  │  │ │ │
│  │  │         │  │on A     │  │on A + B │  │ (pauses) │  │  │ │ │
│  │  └─────────┘  └─────────┘  └─────────┘  └──────────┘  │  │ │ │
│  │       │             │             │             │        │  │ │ │
│  │       └─────────────┴─────────────┴─────────────┘        │  │ │ │
│  │                     shared RunContext.outputs             ├──┘ │ │
│  │                                                          │    │ │
│  │  ReportAgent                                             │    │ │
│  │  (qwen-plus, temp 0.3)                                   │    │ │
│  │  Synthesises all node outputs into a run summary         │    │ │
│  └──────────────────────────────────────────────────────────┘    │ │
│                                                                   │ │
└───────────────────────────────────────────────────────────────────┴─┘
                                    │ HTTPS
                                    ▼
                    ┌───────────────────────────────┐
                    │      Qwen Cloud (DashScope)    │
                    │                               │
                    │  qwen-plus   (strong agents)  │
                    │  qwen-flash  (worker nodes)   │
                    │  web_search tool              │
                    └───────────────────────────────┘
```

---

## Component breakdown

### Browser (`frontend/index.html`)

A single self-contained HTML file. In demo mode it calls the Qwen Cloud API
directly from the browser (no backend needed). When a backend is running, it
routes through the backend so tool secrets never reach the browser.

Key responsibilities:
- **Settings modal** — API key stored in `sessionStorage` only (never
  `localStorage`, never persisted to disk)
- **Workflow canvas** — renders the DAG as positioned node cards with SVG
  edges; updates live as SSE events arrive
- **HITL overlay** — blocks execution and prompts the user when a node's
  confidence falls below its threshold or when the node type is `hitl`
- **Comparison modal** — runs a single-agent baseline alongside the full
  pipeline and scores both outputs for the judging criterion of measurable
  improvement over a single-agent approach
- **History modal** — persists past runs to `localStorage` (run data only,
  not credentials) and replays them on demand
- **Export** — generates Markdown or a print-ready PDF from the ReportAgent
  output after a run completes

### FastAPI server (`backend/server.py`)

HTTP boundary. Every endpoint except `/health` requires `Authorization: Bearer
<key>`. Rate limiting is applied via `slowapi` with a custom key function that
buckets by API key fingerprint rather than raw IP (see security audit).

Run-scoped endpoints (`/api/stream`, `/api/result`, `/api/human`) additionally
call `_verify_run_owner()`, which compares a SHA-256 fingerprint of the
caller's key against the fingerprint stored when the run was created. Both
"run not found" and "run belongs to someone else" return identical `404`
responses to prevent probing which run_ids are valid.

The `/api/tool` endpoint executes tool actions (email, Slack, GitHub) using
secrets from environment variables. The browser never sees those secrets.

### Agent pipeline (`backend/pipeline.py`, `backend/agents.py`)

**ArchitectAgent** — receives the sanitised workflow string (prompt injection
patterns, control characters, and oversized inputs are all rejected before
this call). Calls `qwen-plus` at `temperature=0.1` to maximise determinism.
Returns a structured DAG JSON.

**PlannerAgent** — pure Python, no Qwen call, intentionally free. Validates
the DAG with a DFS cycle detector and dependency graph traversal. Scans all
`prompt_template` fields for injected external URLs. Enriches nodes with token
estimates, retry budgets, and parallel execution groups.

**DAGEngine** — `asyncio`-based topological executor. The main loop:
1. Initialises all nodes as `pending`
2. Fires every node whose `input_from` dependencies are all `done`, using
   `asyncio.create_task` so independent nodes run concurrently
3. Signals progress via `asyncio.Event` after each terminal state change
   (with a re-check guard to prevent the TOCTOU race where a completion
   signal arrives between the terminal check and the wait call)
4. On failure: exponential backoff retry up to `max_retries`; `ValueError`
   from `_build_prompt` (unresolvable placeholder) fails immediately without
   retrying — structural errors can't be fixed by retrying
5. On low confidence or `hitl` node type: emits `node_hitl` event, polls
   `ctx.human_decisions` until the user's decision arrives via
   `POST /api/human/{run_id}/{node_id}` or a 5-minute timeout elapses

**ReportAgent** — calls `qwen-plus` with all node outputs (capped at 400
chars per node to stay within the context window). Returns a structured
summary with status, plain-English description, and next steps.

### Shared HTTP client (`backend/agents.py`)

A single `httpx.AsyncClient` instance is shared across all Qwen calls and
tool executor HTTP calls. Configured explicitly with `verify=True` (SSL always
on) and `follow_redirects=False` (prevents redirect-based SSRF). Closed
cleanly on server shutdown via `@app.on_event("shutdown")`.

---

## Data flow — single run

```
1. POST /api/run
   - Auth check
   - Rate limit check (keyed on API key fingerprint)
   - run_id = uuid4().hex (32 chars)
   - _owner_key[run_id] = sha256(api_key)
   - asyncio.create_task(_run())
   - Return {run_id} immediately

2. GET /api/stream/{run_id}  [client opens SSE connection]
   - Auth check
   - Ownership check
   - Rate limit check
   - Yields from asyncio.Queue until run_done or run_error

3. Background: _run() executes pipeline
   a. sanitise_workflow(workflow)
   b. ArchitectAgent -> dag
   c. _check_dag_for_injection(dag)
   d. PlannerAgent -> plan (validates, enriches)
   e. validate_inputs(inputs, dag)
   f. DAGEngine.run()
      - node events -> SSE queue -> client
      - HITL: pause, wait for POST /api/human
      - Parallel: independent nodes fire concurrently
   g. ReportAgent -> report
   h. _results[run_id] = result
   i. SSE: run_done event -> client closes stream

4. GET /api/result/{run_id}  [optional poll after stream closes]
   - Auth check
   - Ownership check
   - Returns full result dict
```

---

## Node types

| Type | Worker | Description |
|---|---|---|
| `web_search` | `_web_search_worker` | Calls `qwen-flash` with `web_search` tool enabled |
| `qwen_reason` | `_reason_worker` | `qwen-flash` with structured JSON output, reasoning prompt |
| `qwen_compose` | `_compose_worker` | `qwen-flash` with higher temperature for writing tasks |
| `hitl` | — | Surfaces the built prompt for human review; no model call |
| `tool_call` | `_tool_call_worker` | `qwen-flash` formats content, then real tool executor fires |

---

## Parallel execution

PlannerAgent computes `parallel_groups` — a topologically sorted list of lists
where nodes in the same group have no dependency between them and can fire
simultaneously. The DAGEngine implements this naturally: the main loop fires
all `_resolved` nodes each tick via `asyncio.create_task`, which schedules
them concurrently within the same event loop without any explicit group logic.

Example — competitor analysis workflow:

```
Level 0: [research_product_features, research_funding_news]  <- parallel
Level 1: [synthesise_report]                                 <- waits for both
```

Both Level 0 nodes fire at the same tick. `synthesise_report` only fires once
both Level 0 nodes reach `done` state.

---

## Deployment (Alibaba Cloud ECS)

See [`alibaba-cloud-deployment.md`](alibaba-cloud-deployment.md) for the full
proof of deployment. Summary:

- Single ECS instance (Ubuntu 22.04)
- `uvicorn server:app --host 0.0.0.0 --port 8000`
- Environment variables set before launch (secrets, CORS origins, rate limits)
- No database — all run state is in-memory (by design for the hackathon scope;
  see the security audit's "further hardening" section for the Redis migration
  path for production scale)