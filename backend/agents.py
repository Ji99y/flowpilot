"""
FlowPilot Agents
"""

import json
import re
import httpx

DASHSCOPE_URL = "https://dashscope-intl.aliyuncs.com/compatible-mode/v1/chat/completions"
MODEL_STRONG  = "qwen-plus"
MODEL_FAST    = "qwen-flash"

# ── Shared HTTP client (connection pool, not per-call) ────────────────────────
_client: httpx.AsyncClient | None = None

def get_client() -> httpx.AsyncClient:
    global _client
    if _client is None or _client.is_closed:
        _client = httpx.AsyncClient(
            timeout=60,
            verify=True,             # explicit — never disable SSL in production
            follow_redirects=False,  # explicit — prevent redirect-based SSRF
        )
    return _client


# ── Shared utilities ──────────────────────────────────────────────────────────

def parse_json(text: str) -> dict | list:
    """Strip markdown fences then parse JSON. Single implementation for all callers."""
    text = re.sub(r"```json\s*", "", text)
    text = re.sub(r"```\s*",     "", text)
    return json.loads(text.strip())


# ── Input sanitisation ────────────────────────────────────────────────────────

MAX_WORKFLOW_LEN = 2000

# Control characters except tab (\x09) and newline (\x0a)
_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")

# External URLs in prompt_template — DashScope is the only legitimate outbound target
# Any other URL in a generated prompt_template is a sign of prompt injection
_EXTERNAL_URL = re.compile(
    r"https?://(?!dashscope[-\w]*\.aliyuncs\.com)[\w\-.]+",
    re.IGNORECASE,
)

# Classic injection phrase patterns
_INJECTION_PATTERNS = re.compile(
    r"ignore\s+(all\s+)?previous\s+instructions"
    r"|disregard\s+(all\s+)?prior"
    r"|you\s+are\s+now\s+a"
    r"|system\s+prompt"
    r"|jailbreak",
    re.IGNORECASE,
)


def sanitise_workflow(workflow: str) -> str:
    """
    Validate and clean the raw workflow string before sending to Qwen.

    Raises ValueError for inputs that are too long, contain control
    characters, or show clear prompt injection patterns.
    """
    if not workflow or not workflow.strip():
        raise ValueError("Workflow description must not be empty")

    if len(workflow) > MAX_WORKFLOW_LEN:
        raise ValueError(
            f"Workflow too long: {len(workflow)} chars (max {MAX_WORKFLOW_LEN}). "
            f"Keep descriptions concise."
        )

    # Strip null bytes and non-printable control characters
    cleaned = _CONTROL_CHARS.sub("", workflow).strip()

    # Flag obvious injection attempts — reject rather than sanitise
    if _INJECTION_PATTERNS.search(cleaned):
        raise ValueError(
            "Workflow description contains disallowed patterns. "
            "Please describe a genuine business workflow."
        )

    return cleaned


def _check_dag_for_injection(dag: dict) -> list[str]:
    """
    Scan ArchitectAgent's output for prompt injection artefacts.
    Returns a list of warning strings — callers decide whether to block or warn.
    """
    warnings = []
    for n in dag.get("nodes", []):
        template = n.get("prompt_template", "")

        # External URLs in a generated template = likely injection
        urls = _EXTERNAL_URL.findall(template)
        if urls:
            warnings.append(
                f"Node '{n['id']}' prompt_template contains external URL(s): {urls}. "
                f"Possible prompt injection — review before executing."
            )

        # Injection phrases surviving into generated output
        if _INJECTION_PATTERNS.search(template):
            warnings.append(
                f"Node '{n['id']}' prompt_template contains injection-like pattern."
            )

    return warnings


def _extract_worker_result(raw: str, default_confidence: float) -> dict:
    """Parse a worker response, falling back gracefully on malformed JSON."""
    try:
        result = parse_json(raw)
        return {
            "output":     result.get("output", raw),
            "confidence": float(result.get("confidence", default_confidence)),
        }
    except Exception:
        return {"output": raw, "confidence": default_confidence}


async def call_qwen(
    api_key:     str,
    system:      str,
    user:        str,
    model:       str   = MODEL_STRONG,
    temperature: float = 0.2,
    max_tokens:  int   = 1200,
    tools:       list  = None,
) -> str:
    body = {
        "model":       model,
        "temperature": temperature,
        "max_tokens":  max_tokens,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user",   "content": user},
        ],
    }
    if tools:
        body["tools"] = tools

    resp = await get_client().post(
        DASHSCOPE_URL,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type":  "application/json",
        },
        json=body,
    )
    resp.raise_for_status()

    message = resp.json()["choices"][0]["message"]
    content = message.get("content") or ""

    # Tool-use responses return content as a list of typed blocks
    if isinstance(content, list):
        content = " ".join(
            block.get("text", "")
            for block in content
            if isinstance(block, dict) and block.get("type") == "text"
        )

    return content


# ── Agent 1: ArchitectAgent ───────────────────────────────────────────────────

ARCHITECT_SYSTEM = """You are ArchitectAgent. Parse a natural language workflow description into a DAG.

Output ONLY valid JSON — no markdown, no explanation:
{
  "title": "short workflow name",
  "nodes": [
    {
      "id": "n1",
      "label": "Human-readable step name",
      "type": "web_search | qwen_reason | qwen_compose | hitl",
      "input_from": [],
      "prompt_template": "Instruction for this step. Reference upstream data as {output_key}.",
      "output_key": "unique_snake_case_key",
      "confidence_threshold": 0.75
    }
  ]
}

Rules:
- 3 to 6 nodes maximum — keep steps atomic
- input_from: list of node IDs that must finish before this one starts
- output_key: unique across all nodes, snake_case
- prompt_template: concrete instruction; reference upstream keys as {key}

Node types:
- web_search   → research, lookup, data-gathering
- qwen_reason  → analysis, scoring, classification, decisions
- qwen_compose → writing, drafting, formatting
- hitl         → requires human approval before proceeding"""


async def architect_agent(api_key: str, workflow: str) -> dict:
    # Sanitise before any model call — reject bad input early
    workflow = sanitise_workflow(workflow)

    raw = await call_qwen(
        api_key,
        system      = ARCHITECT_SYSTEM,
        user        = workflow,
        model       = MODEL_STRONG,
        temperature = 0.1,
    )
    dag = parse_json(raw)

    # Scan the generated DAG for injection artefacts
    injection_warnings = _check_dag_for_injection(dag)
    if injection_warnings:
        # Surface as a non-fatal field — planner will include in its warnings
        dag["_injection_warnings"] = injection_warnings

    return dag


# ── Agent 2: PlannerAgent (pure Python — no API call) ─────────────────────────

COST_INPUT_PER_M  = 0.40
COST_OUTPUT_PER_M = 1.20

TOKEN_ESTIMATES = {
    "web_search":   {"input": 600, "output": 400},
    "qwen_reason":  {"input": 500, "output": 300},
    "qwen_compose": {"input": 500, "output": 450},
    "hitl":         {"input": 200, "output": 50},
}

RETRY_DEFAULTS = {
    "web_search":   3,
    "qwen_reason":  2,
    "qwen_compose": 2,
    "hitl":         0,
}


def _validate_dag(dag: dict) -> list[str]:
    nodes    = dag.get("nodes", [])
    node_ids = {n["id"] for n in nodes}
    all_keys = {n["output_key"] for n in nodes}
    warnings = []
    keys_seen: set[str] = set()

    for n in nodes:
        for dep in n.get("input_from", []):
            if dep not in node_ids:
                warnings.append(f"Node {n['id']} depends on '{dep}' which does not exist")

        for ref in re.findall(r"\{(\w+)\}", n.get("prompt_template", "")):
            if ref not in all_keys:
                warnings.append(f"Node {n['id']} references '{{{ref}}}' — supply in run inputs")

        k = n["output_key"]
        if k in keys_seen:
            warnings.append(f"Duplicate output_key '{k}'")
        keys_seen.add(k)

    # Cycle detection via DFS — a cycle means the engine will never terminate
    adj = {n["id"]: set(n.get("input_from", [])) for n in nodes}
    visited: set[str] = set()
    in_stack: set[str] = set()

    def has_cycle(nid: str) -> bool:
        visited.add(nid)
        in_stack.add(nid)
        for dep in adj.get(nid, set()):
            if dep not in visited:
                if has_cycle(dep):
                    return True
            elif dep in in_stack:
                return True
        in_stack.discard(nid)
        return False

    for nid in adj:
        if nid not in visited:
            if has_cycle(nid):
                warnings.append(f"Cycle detected in DAG involving node '{nid}' — engine will deadlock")
                break

    return warnings


def _enrich_nodes(dag: dict) -> tuple[list[dict], float]:
    enriched   = []
    total_cost = 0.0

    for n in dag.get("nodes", []):
        t         = n.get("type", "qwen_reason")
        est       = TOKEN_ESTIMATES.get(t, TOKEN_ESTIMATES["qwen_reason"])
        node_cost = (est["input"] * COST_INPUT_PER_M + est["output"] * COST_OUTPUT_PER_M) / 1_000_000
        total_cost += node_cost
        enriched.append({
            "id":                      n["id"],
            "estimated_input_tokens":  est["input"],
            "estimated_output_tokens": est["output"],
            "estimated_cost_usd":      round(node_cost, 6),
            "max_retries":             RETRY_DEFAULTS.get(t, 2),
        })

    return enriched, round(total_cost, 6)


def _parallel_groups(dag: dict) -> list[list[str]]:
    nodes   = dag.get("nodes", [])
    depth   = {n["id"]: 0 for n in nodes}
    changed = True

    while changed:
        changed = False
        for n in nodes:
            for dep in n.get("input_from", []):
                if depth.get(dep, 0) + 1 > depth[n["id"]]:
                    depth[n["id"]] = depth[dep] + 1
                    changed = True

    levels: dict[int, list[str]] = {}
    for nid, d in depth.items():
        levels.setdefault(d, []).append(nid)

    return [levels[d] for d in sorted(levels)]


def planner_agent(dag: dict) -> dict:
    """Pure validation + enrichment. No API call, no api_key needed."""
    warnings        = _validate_dag(dag)

    # Merge any injection warnings flagged by ArchitectAgent
    warnings.extend(dag.pop("_injection_warnings", []))

    enriched, cost  = _enrich_nodes(dag)
    groups          = _parallel_groups(dag)
    hard_errors     = [w for w in warnings if "does not exist" in w or "Duplicate" in w or "injection" in w.lower()]

    return {
        "valid":              len(hard_errors) == 0,
        "warnings":           warnings,
        "enriched_nodes":     enriched,
        "estimated_cost_usd": cost,
        "parallel_groups":    groups,
    }


# ── Workers ───────────────────────────────────────────────────────────────────

def _build_prompt(template: str, upstream: dict) -> str:
    """
    Replace {key} placeholders with upstream output values.
    Raises ValueError on unreplaced placeholders so the caller can surface
    the real error (upstream failure) instead of sending garbage to Qwen.
    """
    prompt = template
    for key, value in upstream.items():
        if value is not None:
            prompt = prompt.replace(f"{{{key}}}", str(value)[:2000])

    # Detect any placeholders that weren't resolved
    unresolved = re.findall(r"\{(\w+)\}", prompt)
    if unresolved:
        raise ValueError(
            f"Unresolved prompt placeholders: {unresolved}. "
            f"Upstream outputs available: {list(upstream.keys())}"
        )
    return prompt


def _worker_system(label: str, instruction: str, schema: str) -> str:
    return (
        f'You are executing workflow step: "{label}". {instruction} '
        f'Output ONLY valid JSON, no markdown: {schema}'
    )


async def _web_search_worker(node, prompt: str, api_key: str) -> dict:
    system = _worker_system(
        node.label,
        "Search the web for current, factual information.",
        '{"output": "your findings", "confidence": 0.9}',
    )
    raw = await call_qwen(
        api_key, system, prompt,
        model       = MODEL_FAST,
        temperature = 0.2,
        max_tokens  = 1000,
        tools       = [{"type": "web_search"}],
    )
    return _extract_worker_result(raw, default_confidence=0.8)


async def _reason_worker(node, prompt: str, api_key: str) -> dict:
    system = _worker_system(
        node.label,
        "Reason carefully and produce a structured answer. Set confidence honestly — low confidence triggers human review.",
        '{"output": "your analysis", "confidence": 0.85}',
    )
    raw = await call_qwen(api_key, system, prompt, model=MODEL_FAST, temperature=0.2)
    return _extract_worker_result(raw, default_confidence=0.75)


async def _compose_worker(node, prompt: str, api_key: str) -> dict:
    system = _worker_system(
        node.label,
        "Write clear, professional output. Be specific and actionable.",
        '{"output": "your composed text", "confidence": 0.9}',
    )
    raw = await call_qwen(api_key, system, prompt, model=MODEL_FAST, temperature=0.4)
    return _extract_worker_result(raw, default_confidence=0.85)


_WORKER_MAP = {
    "web_search":   _web_search_worker,
    "qwen_reason":  _reason_worker,
    "qwen_compose": _compose_worker,
}


async def worker_fn(node, upstream: dict, api_key: str) -> dict:
    prompt = _build_prompt(node.prompt_template, upstream)
    if node.type == "hitl":
        return {"output": prompt, "confidence": 0.0}
    fn = _WORKER_MAP.get(node.type, _reason_worker)
    return await fn(node, prompt, api_key)


# ── Tool executors (real external actions, server-side only) ─────────────────
# Called from server.py's /api/tool endpoint. tool_config holds credentials
# read from environment variables — the browser never sees them (see Fix 7
# from the security audit). When a credential is missing, falls back to a
# clearly-labelled mock so the demo still works without real accounts wired up.

async def _tool_send_email(payload: str, tool_config: dict) -> dict:
    key    = tool_config.get("MAILGUN_KEY", "")
    domain = tool_config.get("MAILGUN_DOMAIN", "")
    to     = tool_config.get("EMAIL_TO", "")

    if not (key and domain and to):
        return {
            "output":     f"[MOCK EMAIL — no Mailgun credentials configured]\n\nTo: {to or '(not set)'}\n\n{payload}",
            "tool_used":  "email_mock",
        }

    client = get_client()
    resp = await client.post(
        f"https://api.mailgun.net/v3/{domain}/messages",
        auth=("api", key),
        data={
            "from":    f"FlowPilot <flowpilot@{domain}>",
            "to":      to,
            "subject": "FlowPilot workflow output",
            "text":    payload,
        },
    )
    resp.raise_for_status()
    return {"output": f"Email sent to {to} via Mailgun", "tool_used": "email_mailgun"}


async def _tool_slack_notify(payload: str, tool_config: dict) -> dict:
    webhook = tool_config.get("SLACK_WEBHOOK", "")

    if not webhook:
        return {
            "output":    f"[MOCK SLACK MESSAGE — no webhook configured]\n\n{payload}",
            "tool_used": "slack_mock",
        }

    client = get_client()
    resp = await client.post(webhook, json={"text": payload})
    resp.raise_for_status()
    return {"output": "Slack message posted", "tool_used": "slack_webhook"}


async def _tool_github_comment(payload: str, tool_config: dict) -> dict:
    token = tool_config.get("GITHUB_TOKEN", "")
    repo  = tool_config.get("GITHUB_REPO", "")
    pr    = tool_config.get("GITHUB_PR", "")

    if not (token and repo and pr):
        return {
            "output":    f"[MOCK GITHUB COMMENT — no token/repo/PR configured]\n\n{payload}",
            "tool_used": "github_mock",
        }

    client = get_client()
    resp = await client.post(
        f"https://api.github.com/repos/{repo}/issues/{pr}/comments",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept":        "application/vnd.github+json",
        },
        json={"body": payload},
    )
    resp.raise_for_status()
    return {"output": f"Comment posted to {repo}#{pr}", "tool_used": "github_comment"}


# ── Agent 3: ReportAgent ──────────────────────────────────────────────────────

REPORT_SYSTEM = """You are ReportAgent. Summarise a completed workflow execution.
Output ONLY valid JSON, no markdown:
{
  "title": "workflow title",
  "summary": "2-3 sentence plain English summary of what was accomplished",
  "key_outputs": {"step label": "one-line description of what was produced"},
  "issues": ["any problems or retries worth flagging"],
  "next_steps": ["1-2 concrete follow-up actions"]
}"""


async def report_agent(api_key: str, dag: dict, ctx) -> dict:
    node_map = {n["id"]: n for n in dag.get("nodes", [])}
    states   = [r.state.value for r in ctx.results.values()]
    n_done, n_failed, n_skipped = states.count("done"), states.count("failed"), states.count("skipped")
    total    = len(states)

    overall_status = (
        "completed" if n_failed == 0 and n_skipped == 0
        else "failed"  if n_done == 0
        else "partial"
    )

    run_summary = {
        node_map.get(nid, {}).get("label", nid): {
            "state":      r.state.value,
            "confidence": round(r.confidence, 2),
            "duration_ms":r.duration_ms,
            "retries":    r.retries,
            "error":      r.error,
            "output":     str(ctx.outputs.get(node_map.get(nid, {}).get("output_key", ""), ""))[:400],
        }
        for nid, r in ctx.results.items()
    }

    user = (
        f"Workflow: {dag.get('title', 'Untitled')}\n"
        f"Status: {n_done}/{total} nodes completed, {n_failed} failed, {n_skipped} skipped\n\n"
        f"Node results:\n{json.dumps(run_summary, indent=2)}"
    )

    raw = await call_qwen(api_key, REPORT_SYSTEM, user, model=MODEL_STRONG, temperature=0.3)

    try:
        report = parse_json(raw)
    except Exception:
        report = {"summary": raw}

    report["run_id"]     = ctx.run_id
    report["status"]     = overall_status
    report["node_count"] = {"done": n_done, "failed": n_failed, "skipped": n_skipped, "total": total}
    return report