"""
FlowPilot — DAG Execution Engine
"""

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Coroutine


# ── Error sanitiser ──────────────────────────────────────────────────────────
# Exception strings in SSE events are client-visible.
# Only pass safe known-prefix messages — everything else gets a generic string.

_SAFE_ERROR_PREFIXES = (
    "Unresolved prompt placeholders",
    "Workflow too long",
    "Workflow description",
    "Node ",
    "Input key",
    "Cycle detected",
    "timeout",
)

def _safe_error(exc: Exception) -> str:
    msg = str(exc)
    if any(msg.startswith(p) for p in _SAFE_ERROR_PREFIXES):
        return msg
    return f"{type(exc).__name__}: step execution failed"


class NodeState(str, Enum):
    PENDING        = "pending"
    RUNNING        = "running"
    DONE           = "done"
    FAILED         = "failed"
    WAITING_HUMAN  = "waiting_human"
    SKIPPED        = "skipped"


_TERMINAL = frozenset({NodeState.DONE, NodeState.FAILED, NodeState.SKIPPED})


@dataclass
class DAGNode:
    id:                   str
    label:                str
    type:                 str
    input_from:           list[str]
    prompt_template:      str
    output_key:           str
    confidence_threshold: float = 0.7
    max_retries:          int   = 2


@dataclass
class NodeResult:
    node_id:     str
    state:       NodeState
    output:      Any   = None
    confidence:  float = 1.0
    error:       str   = None
    retries:     int   = 0
    started_at:  float = 0.0
    finished_at: float = 0.0

    @property
    def duration_ms(self) -> int:
        if self.finished_at and self.started_at:
            return int((self.finished_at - self.started_at) * 1000)
        return 0


@dataclass
class RunContext:
    run_id:          str
    outputs:         dict[str, Any]        = field(default_factory=dict)
    results:         dict[str, NodeResult] = field(default_factory=dict)
    _decisions:      dict[str, asyncio.Event] = field(default_factory=dict)
    _decision_vals:  dict[str, bool]          = field(default_factory=dict)
    _lock:           asyncio.Lock             = field(default_factory=asyncio.Lock)

    async def set_output(self, key: str, value: Any) -> None:
        async with self._lock:
            self.outputs[key] = value

    def upstream_outputs(self, node: DAGNode) -> dict[str, Any]:
        """
        Return all outputs produced so far, keyed by output_key.
        _build_prompt substitutes {output_key} placeholders — it needs
        the full outputs dict, not a node-ID-keyed subset.
        Node.input_from lists dep IDs for ordering only; placeholders
        in prompt_template reference output_keys, not node IDs.
        """
        return dict(self.outputs)

    def register_hitl(self, node_id: str) -> asyncio.Event:
        """Create and return the event a HITL node will await."""
        ev = asyncio.Event()
        self._decisions[node_id] = ev
        return ev

    def resolve_hitl(self, node_id: str, approved: bool) -> None:
        """Called by the server when a human makes a decision."""
        self._decision_vals[node_id] = approved
        if node_id in self._decisions:
            self._decisions[node_id].set()


WorkerFn = Callable[[DAGNode, dict[str, Any], str], Coroutine[Any, Any, dict]]


class DAGEngine:

    def __init__(
        self,
        nodes:     list[DAGNode],
        worker_fn: WorkerFn,
        api_key:   str,
        on_event:  Callable[[str, str, dict], None] | None = None,
        run_id:    str | None = None,   # caller-supplied; avoids second uuid allocation
    ):
        self.nodes     = {n.id: n for n in nodes}
        self.worker_fn = worker_fn
        self.api_key   = api_key
        self.on_event  = on_event
        self.ctx       = RunContext(run_id=run_id or uuid.uuid4().hex.upper())
        self._progress = asyncio.Event()

    def _emit(self, event: str, payload: dict) -> None:
        if self.on_event:
            self.on_event(self.ctx.run_id, event, payload)

    def _state(self, nid: str) -> NodeState:
        """O(1) state lookup — no throwaway object allocation."""
        r = self.ctx.results.get(nid)
        return r.state if r else NodeState.PENDING

    def _resolved(self, node: DAGNode) -> bool:
        return all(self._state(dep) == NodeState.DONE for dep in node.input_from)

    def _all_terminal(self) -> bool:
        return all(self._state(nid) in _TERMINAL for nid in self.nodes)

    async def _run_node(self, node: DAGNode) -> None:
        result = NodeResult(node_id=node.id, state=NodeState.RUNNING, started_at=time.time())
        self.ctx.results[node.id] = result
        self._emit("node_start", {"node_id": node.id, "label": node.label, "type": node.type})

        upstream = self.ctx.upstream_outputs(node)
        attempt  = 0

        while attempt <= node.max_retries:
            try:
                raw        = await self.worker_fn(node, upstream, self.api_key)
                output     = raw.get("output", "")
                confidence = float(raw.get("confidence", 1.0))

                # ── HITL gate ─────────────────────────────────────────────────
                if node.type == "hitl" or confidence < node.confidence_threshold:
                    result.state      = NodeState.WAITING_HUMAN
                    result.output     = output
                    result.confidence = confidence
                    self.ctx.results[node.id] = result
                    self._emit("node_hitl", {
                        "node_id":    node.id,
                        "label":      node.label,
                        "output":     output,
                        "confidence": confidence,
                    })

                    ev = self.ctx.register_hitl(node.id)
                    timed_out = False
                    try:
                        await asyncio.wait_for(ev.wait(), timeout=300)
                    except asyncio.TimeoutError:
                        timed_out = True

                    approved = self.ctx._decision_vals.get(node.id, False)

                    if not approved:
                        reason = "timeout — no decision received within 5 minutes" if timed_out else "rejected by human"
                        result.state       = NodeState.SKIPPED
                        result.error       = reason
                        result.finished_at = time.time()
                        self.ctx.results[node.id] = result
                        self._emit("node_skip", {"node_id": node.id, "reason": reason})
                        self._progress.set()
                        return

                # ── success ───────────────────────────────────────────────────
                result.state       = NodeState.DONE
                result.output      = output
                result.confidence  = confidence
                result.retries     = attempt
                result.finished_at = time.time()
                self.ctx.results[node.id] = result
                await self.ctx.set_output(node.output_key, output)

                self._emit("node_done", {
                    "node_id":     node.id,
                    "label":       node.label,
                    "output_key":  node.output_key,
                    "confidence":  confidence,
                    "duration_ms": result.duration_ms,
                    "retries":     attempt,
                })
                self._progress.set()
                return

            except ValueError as exc:
                # ValueError from _build_prompt = structural problem (unresolved placeholder).
                # Retrying won't help — fail immediately without burning retry budget.
                result.state       = NodeState.FAILED
                result.error       = str(exc)
                result.retries     = 0
                result.finished_at = time.time()
                self.ctx.results[node.id] = result
                self._emit("node_fail", {"node_id": node.id, "error": _safe_error(exc)})
                self._progress.set()
                return

            except Exception as exc:
                attempt += 1
                self._emit("node_retry", {"node_id": node.id, "attempt": attempt, "error": _safe_error(exc)})
                if attempt > node.max_retries:
                    result.state       = NodeState.FAILED
                    result.error       = str(exc)
                    result.retries     = attempt - 1
                    result.finished_at = time.time()
                    self.ctx.results[node.id] = result
                    self._emit("node_fail", {"node_id": node.id, "error": _safe_error(exc)})
                    self._progress.set()
                    return
                await asyncio.sleep(1.5 ** attempt)

    async def run(self) -> RunContext:
        for nid in self.nodes:
            self.ctx.results[nid] = NodeResult(node_id=nid, state=NodeState.PENDING)

        self._emit("run_start", {"run_id": self.ctx.run_id, "nodes": list(self.nodes.keys())})

        dispatched: set[str] = set()  # nodes ever fired — prevents double-dispatch

        while not self._all_terminal():
            # Fire every newly-unblocked node
            for nid, node in self.nodes.items():
                state = self._state(nid)
                if nid in dispatched or state in _TERMINAL or state == NodeState.WAITING_HUMAN:
                    continue
                if self._resolved(node):
                    dispatched.add(nid)
                    asyncio.create_task(self._run_node(node))

            # Sleep until a node signals progress — no busy-wait.
            # We clear THEN wait, but a task may have set the event between
            # our _all_terminal() check and here. Re-check after clearing
            # so we never wait on an already-complete run.
            self._progress.clear()
            if not self._all_terminal():
                await self._progress.wait()

        self._emit("run_done", {
            "run_id":  self.ctx.run_id,
            "summary": {nid: r.state.value for nid, r in self.ctx.results.items()},
        })
        return self.ctx