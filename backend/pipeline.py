"""
FlowPilot Pipeline Orchestrator
"""

from engine import DAGEngine, DAGNode
from agents import architect_agent, planner_agent, worker_fn, report_agent

# ── Input validation ──────────────────────────────────────────────────────────
MAX_INPUTS      = 20
MAX_KEY_LEN     = 100
MAX_VALUE_LEN   = 2000

def validate_inputs(inputs: dict, dag: dict) -> dict:
    """
    Validate user-supplied run inputs before seeding into the engine context.

    Rules:
    1. No more than MAX_INPUTS keys — prevents memory abuse
    2. Keys must not collide with any DAG output_key — prevents silent node override
    3. Keys and values must be strings within length limits
    4. No null bytes in keys or values

    Returns the validated inputs dict.
    Raises ValueError describing exactly what was wrong.
    """
    if not inputs:
        return {}

    if len(inputs) > MAX_INPUTS:
        raise ValueError(
            f"Too many input keys: {len(inputs)} (max {MAX_INPUTS})"
        )

    dag_output_keys = {n["output_key"] for n in dag.get("nodes", [])}

    clean = {}
    for key, value in inputs.items():
        # Key validation
        if not isinstance(key, str):
            raise ValueError(f"Input key must be a string, got {type(key).__name__}: {key!r}")
        if len(key) > MAX_KEY_LEN:
            raise ValueError(f"Input key too long: {key[:30]!r}… ({len(key)} chars, max {MAX_KEY_LEN})")
        if "\x00" in key:
            raise ValueError(f"Input key contains null byte: {key!r}")

        # Collision check — user cannot pre-fill what a node produces
        if key in dag_output_keys:
            raise ValueError(
                f"Input key '{key}' conflicts with DAG output_key. "
                f"User inputs cannot override node outputs."
            )

        # Value validation
        str_value = str(value) if value is not None else ""
        if len(str_value) > MAX_VALUE_LEN:
            raise ValueError(
                f"Input value for '{key}' too long: {len(str_value)} chars (max {MAX_VALUE_LEN})"
            )

        clean[key] = str_value

    return clean


async def run_flowpilot(
    api_key:      str,
    workflow:     str,
    inputs:       dict | None = None,
    on_event:     callable    = None,
    engine_store: dict | None = None,
    run_id:       str | None  = None,   # caller-supplied id; engine uses it, no second uuid
) -> dict:

    def emit(event: str, payload: dict) -> None:
        if on_event:
            on_event(event, payload)

    # Step 1: ArchitectAgent
    emit("agent_start", {"agent": "ArchitectAgent"})
    dag = await architect_agent(api_key, workflow)
    emit("agent_done",  {"agent": "ArchitectAgent", "dag": dag})

    # Step 2: PlannerAgent (no api_key needed)
    emit("agent_start", {"agent": "PlannerAgent"})
    plan = planner_agent(dag)
    emit("agent_done",  {"agent": "PlannerAgent", "plan": plan})

    if not plan["valid"]:
        hard_errors = [w for w in plan["warnings"] if "does not exist" in w or "Duplicate" in w]
        emit("pipeline_error", {"errors": hard_errors})
        return {"error": "Invalid DAG", "details": hard_errors, "dag": dag, "plan": plan}

    if plan["warnings"]:
        emit("plan_warnings", {"warnings": plan["warnings"]})

    # Step 3: Build typed DAGNode objects
    enriched_map = {e["id"]: e for e in plan["enriched_nodes"]}
    nodes = [
        DAGNode(
            id                   = n["id"],
            label                = n["label"],
            type                 = n["type"],
            input_from           = n.get("input_from", []),
            prompt_template      = n.get("prompt_template", n["label"]),
            output_key           = n["output_key"],
            confidence_threshold = n.get("confidence_threshold", 0.7),
            max_retries          = enriched_map.get(n["id"], {}).get("max_retries", 2),
        )
        for n in dag["nodes"]
    ]

    # Step 4: DAGEngine — use caller-supplied run_id so server and engine are in sync
    emit("agent_start", {"agent": "DAGEngine"})
    engine = DAGEngine(
        nodes     = nodes,
        worker_fn = worker_fn,
        api_key   = api_key,
        on_event  = lambda rid, event, payload: emit(event, payload),
        run_id    = run_id,   # None → engine generates its own (standalone use)
    )

    # Register engine so the server can inject HITL decisions via engine.ctx.resolve_hitl()
    if engine_store is not None:
        engine_store[engine.ctx.run_id] = engine

    # Validate and clean user-supplied inputs before seeding into engine context.
    # This prevents callers from overriding node output_keys with arbitrary values.
    if inputs:
        try:
            clean_inputs = validate_inputs(inputs, dag)
        except ValueError as e:
            # ValueError from validate_inputs contains safe user-facing messages
            # (our own text, no internal details)
            safe_msg = str(e)
            emit("pipeline_error", {"errors": [safe_msg]})
            return {"error": "Invalid inputs", "details": safe_msg, "dag": dag, "plan": plan}
        engine.ctx.outputs.update(clean_inputs)

    ctx = await engine.run()
    emit("agent_done", {"agent": "DAGEngine", "run_id": ctx.run_id})

    # Step 5: ReportAgent
    emit("agent_start", {"agent": "ReportAgent"})
    report = await report_agent(api_key, dag, ctx)
    emit("agent_done",  {"agent": "ReportAgent", "report": report})

    return {
        "run_id": ctx.run_id,   # ← single canonical run_id from the engine
        "dag":    dag,
        "plan":   plan,
        "report": report,
    }