"""
FlowPilot — FastAPI Server
"""

import asyncio
import hashlib
import json
import logging
import os
import time
import uuid
from typing import AsyncGenerator

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

from agents import architect_agent, planner_agent
from pipeline import run_flowpilot

logger = logging.getLogger(__name__)

app = FastAPI(title="FlowPilot", version="1.0.0")


def _rate_limit_key(request: Request) -> str:
    """
    Rate limit key — prefers the authenticated API key over raw IP.

    IP-based limiting alone has two failure modes in production:
      1. Behind a load balancer/NAT (the standard ECS deployment), many
         legitimate users share one IP, so one heavy user exhausts the
         budget for everyone else on that gateway.
      2. An attacker with a single API key can rotate IPs (cheap proxy
         pools) to get a fresh rate-limit bucket per IP, multiplying
         their effective request budget.

    Keying on a fingerprint of the Authorization header ties the limit
    to the actual credential being spent against, which is what we
    actually want to protect (the Qwen API budget). Falls back to IP
    for requests with no Authorization header (e.g. malformed requests
    that will be rejected by _extract_api_key anyway, but still need a
    bucket to prevent unauthenticated request flooding).
    """
    auth = request.headers.get("authorization", "")
    if auth.startswith("Bearer ") and len(auth) > 7:
        token = auth[7:].strip()
        if token:
            return "key:" + hashlib.sha256(token.encode()).hexdigest()[:16]
    return "ip:" + get_remote_address(request)

# ── Rate limiter — keyed by API key fingerprint, falls back to IP ────────────
# Limits are intentionally conservative — each /api/run triggers 4-6 Qwen calls.
# Override via RATE_LIMIT_RUN env var e.g. "20/minute" for trusted deployments.
limiter = Limiter(key_func=_rate_limit_key)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# ── CORS — explicit allowlist only, never wildcard ────────────────────────────
# Set ALLOWED_ORIGINS env var as comma-separated list before deploying.
# Defaults to localhost only — safe out of the box.
#
# LOCAL FILE DEMO ONLY: if opening index.html via file://, browsers send
# Origin: null. To allow this temporarily for local testing, set:
#   ALLOWED_ORIGINS=null
# Never include "null" in a production deployment — sandboxed iframes
# also send Origin: null and would gain unauthorised API access.
#
# Example production value:
#   ALLOWED_ORIGINS=https://flowpilot.yourdomain.com
_raw_origins = os.getenv("ALLOWED_ORIGINS", "http://localhost:3000,http://localhost:8080")
ALLOWED_ORIGINS = [o.strip() for o in _raw_origins.split(",") if o.strip()]

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_methods=["GET", "POST"],          # only what the API actually uses
    allow_headers=["Content-Type", "Authorization"],  # Authorization needed for Bearer token
    allow_credentials=False,                # explicit — no cookies/credentials
)

# ── Run store ─────────────────────────────────────────────────────────────────
# All dicts keyed by run_id (the engine's canonical id — no second uuid generated here)
_queues:    dict[str, asyncio.Queue] = {}
_results:   dict[str, dict]          = {}
_engines:   dict[str, object]        = {}   # run_id → DAGEngine (for HITL injection)
_created_at:dict[str, float]         = {}   # run_id → epoch (for TTL eviction)
_owner_key: dict[str, str]           = {}   # run_id → hash of the API key that started it

RUN_TTL_SECONDS = 3600   # evict runs after 1 hour


def _evict_stale_runs() -> None:
    cutoff = time.time() - RUN_TTL_SECONDS
    stale  = [rid for rid, ts in _created_at.items() if ts < cutoff]
    for rid in stale:
        _queues.pop(rid, None)
        _results.pop(rid, None)
        _engines.pop(rid, None)
        _created_at.pop(rid, None)
        _owner_key.pop(rid, None)


# ── Request models ────────────────────────────────────────────────────────────
# api_key is intentionally absent from all request bodies.
# It is passed as: Authorization: Bearer <key>
# This keeps it out of request body logs and middleware captures.

class ParseRequest(BaseModel):
    workflow: str = Field(..., max_length=2000)

class RunRequest(BaseModel):
    workflow: str = Field(..., max_length=2000)
    inputs:   dict = Field(default={}, max_length=20)   # max 20 user-supplied keys

class HumanDecision(BaseModel):
    approved: bool
    note:     str = Field(default="", max_length=500)


# ── API key extractor ─────────────────────────────────────────────────────────
def _extract_api_key(authorization: str) -> str:
    """
    Extract the DashScope API key from the Authorization header.
    Expects: Authorization: Bearer <key>
    Raises HTTP 401 if the header is missing or malformed.

    Note: this validates FORMAT only. It does not verify the key is a real,
    active DashScope credential — that's only confirmed when Qwen is called.
    For endpoints that read existing run data (stream/result/human-decision),
    use _verify_run_owner() in addition to this, so a syntactically valid
    but unrelated key cannot read another caller's results.
    """
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=401,
            detail="Missing or malformed Authorization header. Expected: Bearer <api_key>",
        )
    key = authorization.removeprefix("Bearer ").strip()
    if not key:
        raise HTTPException(status_code=401, detail="API key must not be empty")
    return key


def _key_fingerprint(api_key: str) -> str:
    """
    One-way fingerprint of an API key for ownership comparison.
    We never store or compare the raw key — only this hash — so a leaked
    _owner_key dict (e.g. via a debug endpoint) cannot be used to recover keys.
    """
    return hashlib.sha256(api_key.encode()).hexdigest()


def _verify_run_owner(run_id: str, api_key: str) -> None:
    """
    Confirm the caller's API key matches the key that started this run.
    Raises 403 if the run exists but belongs to a different key, or 404
    if the run doesn't exist — same response either way to avoid leaking
    whether a run_id is valid to an unauthorised caller.
    """
    owner_fp = _owner_key.get(run_id)
    if owner_fp is None:
        raise HTTPException(status_code=404, detail="Run not found")
    if _key_fingerprint(api_key) != owner_fp:
        # Same 404 as "not found" — don't reveal that the run_id is valid
        # but belongs to someone else
        raise HTTPException(status_code=404, detail="Run not found")


# ── SSE helpers ───────────────────────────────────────────────────────────────

def sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


async def _stream(run_id: str) -> AsyncGenerator[str, None]:
    q = _queues.get(run_id)
    if not q:
        yield sse("run_error", {"run_id": run_id, "error": "Run not found"})
        return

    while True:
        try:
            msg = await asyncio.wait_for(q.get(), timeout=60)
            yield msg
            if msg.startswith("event: run_done") or msg.startswith("event: run_error"):
                break
        except asyncio.TimeoutError:
            yield ": keepalive\n\n"


# ── Tool secrets — loaded from env vars, never from client requests ───────────
# Set these on the server before deploying. The browser never sees them.
# If unset, the endpoint returns mock output so the demo still works.
_TOOL_CONFIG = {
    "MAILGUN_KEY":    os.getenv("MAILGUN_KEY",    ""),
    "MAILGUN_DOMAIN": os.getenv("MAILGUN_DOMAIN", ""),
    "EMAIL_TO":       os.getenv("EMAIL_TO",       ""),
    "SLACK_WEBHOOK":  os.getenv("SLACK_WEBHOOK",  ""),
    "GITHUB_TOKEN":   os.getenv("GITHUB_TOKEN",   ""),
    "GITHUB_REPO":    os.getenv("GITHUB_REPO",    ""),
    "GITHUB_PR":      os.getenv("GITHUB_PR",      ""),
}


# ── Routes ────────────────────────────────────────────────────────────────────

@app.get("/health")
def health():
    # Return minimal response — no version or internal state exposed
    return {"status": "ok"}


class ToolRequest(BaseModel):
    tool:    str = Field(..., max_length=50)
    payload: str = Field(..., max_length=5000)


@app.post("/api/tool")
@limiter.limit("30/minute")
async def execute_tool(
    request: Request,
    req: ToolRequest,
    authorization: str = Header(default=""),
):
    """
    Execute an external tool action (email, Slack, GitHub) server-side.
    Secrets are read from env vars — the browser never sees them.
    Falls back to mock output if the relevant env vars are not set.
    """
    # Still require a valid Qwen key so only authenticated users can trigger tools
    _extract_api_key(authorization)

    from agents import _tool_send_email, _tool_slack_notify, _tool_github_comment

    tool_map = {
        "send_email":     _tool_send_email,
        "slack_notify":   _tool_slack_notify,
        "github_comment": _tool_github_comment,
    }

    executor = tool_map.get(req.tool)
    if not executor:
        raise HTTPException(status_code=400, detail="Unknown tool requested")

    try:
        result = await executor(req.payload, _TOOL_CONFIG)
        return {"output": result["output"], "tool_used": result.get("tool_used", req.tool)}
    except Exception as e:
        logger.error("Tool execution error (%s): %s", req.tool, e, exc_info=True)
        raise HTTPException(status_code=500, detail="Tool execution failed")


@app.post("/api/parse")
@limiter.limit(os.getenv("RATE_LIMIT_PARSE", "20/minute"))
async def parse_workflow(
    request: Request,
    req: ParseRequest,
    authorization: str = Header(default=""),
):
    api_key = _extract_api_key(authorization)
    try:
        dag  = await architect_agent(api_key, req.workflow)
        plan = planner_agent(dag)
        return {"dag": dag, "plan": plan}
    except HTTPException:
        raise
    except Exception as e:
        logger.error("parse_workflow error: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Workflow parsing failed")


@app.on_event("startup")
async def _start_eviction_loop() -> None:
    """Background task — evicts stale runs every 5 minutes, off the hot path."""
    async def _loop():
        while True:
            await asyncio.sleep(300)
            _evict_stale_runs()
    asyncio.create_task(_loop())


@app.on_event("shutdown")
async def _close_http_client() -> None:
    """Close the shared httpx client so connections drain cleanly on shutdown."""
    from agents import _client
    if _client and not _client.is_closed:
        await _client.aclose()


@app.post("/api/run")
@limiter.limit(os.getenv("RATE_LIMIT_RUN", "10/minute"))
async def start_run(
    request: Request,
    req: RunRequest,
    authorization: str = Header(default=""),
):
    api_key = _extract_api_key(authorization)

    # Pre-allocate run_id before the task starts so the client
    # can open /api/stream/{run_id} immediately after this response.
    # Full 32-char hex (3.4×10³⁸ combinations) — not enumerable even without rate limiting.
    run_id = uuid.uuid4().hex.upper()
    _queues[run_id]     = asyncio.Queue()
    _created_at[run_id] = time.time()
    _owner_key[run_id]  = _key_fingerprint(api_key)   # bind run to the caller's key

    def on_event(event: str, payload: dict) -> None:
        _queues[run_id].put_nowait(sse(event, {"run_id": run_id, **payload}))

    async def _run() -> None:
        try:
            result = await run_flowpilot(
                api_key      = api_key,     # from header, never from body
                workflow     = req.workflow,
                inputs       = req.inputs,
                on_event     = on_event,
                engine_store = _engines,
                run_id       = run_id,
            )
            _results[run_id] = result
            _queues[run_id].put_nowait(
                sse("run_done", {"run_id": run_id, "report": result["report"]})
            )
        except Exception as e:
            logger.error("run error %s: %s", run_id, e, exc_info=True)
            _queues[run_id].put_nowait(
                sse("run_error", {"run_id": run_id, "error": "Pipeline execution failed"})
            )

    asyncio.create_task(_run())
    return {"run_id": run_id, "status": "started"}


@app.get("/api/stream/{run_id}")
@limiter.limit(os.getenv("RATE_LIMIT_STREAM", "10/minute"))
async def stream(request: Request, run_id: str, authorization: str = Header(default="")):
    api_key = _extract_api_key(authorization)
    _verify_run_owner(run_id, api_key)
    return StreamingResponse(
        _stream(run_id),
        media_type="text/event-stream",
        headers={
            "Cache-Control":     "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/result/{run_id}")
@limiter.limit("60/minute")
async def get_result(request: Request, run_id: str, authorization: str = Header(default="")):
    api_key = _extract_api_key(authorization)
    _verify_run_owner(run_id, api_key)
    if run_id not in _results:
        raise HTTPException(status_code=404, detail="Run not found or still in progress")
    return _results[run_id]


@app.post("/api/human/{run_id}/{node_id}")
@limiter.limit("30/minute")
async def human_decision(
    request: Request,
    run_id: str,
    node_id: str,
    req: HumanDecision,
    authorization: str = Header(default=""),
):
    api_key = _extract_api_key(authorization)
    _verify_run_owner(run_id, api_key)

    engine = _engines.get(run_id)
    if not engine:
        raise HTTPException(status_code=404, detail="Run not found")

    # Resolve via the event-based HITL mechanism — no polling
    engine.ctx.resolve_hitl(node_id, req.approved)

    q = _queues.get(run_id)
    if q:
        q.put_nowait(sse("human_decision", {
            "run_id":   run_id,
            "node_id":  node_id,
            "approved": req.approved,
            # note is not broadcast — stays server-side only
        }))

    return {"status": "recorded", "node_id": node_id, "approved": req.approved}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")