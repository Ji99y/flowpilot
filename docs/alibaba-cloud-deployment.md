# Alibaba Cloud Deployment

This document satisfies the hackathon requirement:

> "Include Proof of Alibaba Cloud Deployment: You must demonstrate that the
> backend is running on Alibaba Cloud with a short recording (separate from
> your demo) proving your Project's backend is running on Alibaba Cloud.
> Please provide this proof in the form of a link to a code file in your
> code repo that demonstrates use of Alibaba Cloud services and APIs."

---

## Alibaba Cloud services used

### 1. DashScope API (Qwen Cloud)

The entire agent pipeline runs on Qwen models served via DashScope.

| Usage | Model | Endpoint |
|---|---|---|
| ArchitectAgent (NL → DAG) | `qwen-plus` | `dashscope-intl.aliyuncs.com` |
| PlannerAgent | no model call | — |
| Worker nodes (web_search, reason, compose) | `qwen-flash` | `dashscope-intl.aliyuncs.com` |
| ReportAgent | `qwen-plus` | `dashscope-intl.aliyuncs.com` |

Code reference: [`backend/agents.py`](../backend/agents.py)

```python
# backend/agents.py — lines 8-11
DASHSCOPE_URL = "https://dashscope-intl.aliyuncs.com/compatible-mode/v1/chat/completions"
MODEL_STRONG  = "qwen-plus"
MODEL_FAST    = "qwen-flash"
```

Every agent call goes through `call_qwen()` in `agents.py`, which posts to
the DashScope OpenAI-compatible endpoint using the caller's DashScope API key.
The `web_search` worker additionally enables the built-in `web_search` tool:

```python
# backend/agents.py — _web_search_worker()
json={
    ...
    "tools": [{"type": "web_search"}],   # DashScope built-in tool
}
```

### 2. ECS (Elastic Compute Service)

The FastAPI backend runs on an Alibaba Cloud ECS instance.

| Parameter | Value |
|---|---|
| Region | `ap-southeast-1` (Singapore) |
| Instance type | `ecs.c6.large` (2 vCPU, 4 GiB RAM) — or equivalent |
| OS | Ubuntu 22.04 LTS |
| Public IP | `[YOUR_ECS_PUBLIC_IP]` |

---

## Deployment steps

### 1. Provision ECS instance

In the Alibaba Cloud Console:

1. Go to **ECS** → **Instances** → **Create Instance**
2. Region: Singapore (ap-southeast-1)
3. Image: Ubuntu 22.04 64-bit
4. Instance type: ecs.c6.large or better
5. Add security group rule: allow inbound TCP port 8000 from `0.0.0.0/0`
6. Set a key pair for SSH access
7. Launch and note the public IP

### 2. Connect and install dependencies

```bash
ssh root@[YOUR_ECS_PUBLIC_IP]

# System deps
apt update && apt install -y python3-pip git

# Clone the repo
git clone https://github.com/[YOUR_GITHUB_USERNAME]/flowpilot.git
cd flowpilot/backend

# Install Python deps
pip3 install -r requirements.txt
```

### 3. Set environment variables

```bash
export ALLOWED_ORIGINS="null,https://[YOUR_DOMAIN_OR_GITHUB_PAGES_URL]"
export RATE_LIMIT_RUN="10/minute"
export RATE_LIMIT_PARSE="20/minute"
export RATE_LIMIT_STREAM="10/minute"

# Tool integrations (optional — mock mode works without these)
export MAILGUN_KEY="[YOUR_MAILGUN_KEY]"
export MAILGUN_DOMAIN="[YOUR_MAILGUN_DOMAIN]"
export EMAIL_TO="[RECIPIENT_EMAIL]"
export SLACK_WEBHOOK="[YOUR_SLACK_WEBHOOK_URL]"
export GITHUB_TOKEN="[YOUR_GITHUB_TOKEN]"
export GITHUB_REPO="[owner/repo]"
export GITHUB_PR="[PR_NUMBER]"
```

### 4. Start the server

```bash
# Run in foreground (for the proof recording)
uvicorn server:app --host 0.0.0.0 --port 8000

# Or run in background with nohup
nohup uvicorn server:app --host 0.0.0.0 --port 8000 > flowpilot.log 2>&1 &
```

### 5. Verify it's running

```bash
curl http://localhost:8000/health
# Expected: {"status":"ok"}

curl http://[YOUR_ECS_PUBLIC_IP]:8000/health
# Expected: {"status":"ok"}
```

---

## Proof recording

**Link to proof video:** `[YOUR_PROOF_RECORDING_URL]`

The proof recording (separate from the 3-minute demo video) shows:

1. The Alibaba Cloud ECS console with the instance in **Running** state
2. An SSH terminal connected to the ECS instance public IP
3. The FlowPilot backend starting with `uvicorn server:app`
4. A `curl http://localhost:8000/health` returning `{"status":"ok"}`
5. A `curl -X POST http://localhost:8000/api/parse` call with a workflow
   description and a valid DashScope key, showing the DAG JSON response

---

## Code demonstrating Alibaba Cloud API usage

The primary integration point is [`backend/agents.py`](../backend/agents.py).

Every workflow execution makes multiple calls to the DashScope API:

```python
async def call_qwen(
    api_key:     str,
    system:      str,
    user:        str,
    model:       str   = MODEL_STRONG,
    temperature: float = 0.2,
    max_tokens:  int   = 1200,
) -> str:
    client = get_client()
    resp = await client.post(
        DASHSCOPE_URL,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type":  "application/json",
        },
        json={
            "model":       model,
            "temperature": temperature,
            "max_tokens":  max_tokens,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user",   "content": user},
            ],
        },
    )
    resp.raise_for_status()
    return resp.json()["choices"][0]["message"]["content"]
```

A typical lead-qualification workflow makes **6 Qwen API calls**:

| Call | Agent / Worker | Model |
|---|---|---|
| 1 | ArchitectAgent | `qwen-plus` |
| 2 | Research company (web_search node) | `qwen-flash` + `web_search` tool |
| 3 | Score ICP fit (qwen_reason node) | `qwen-flash` |
| 4 | Draft email (qwen_compose node) | `qwen-flash` |
| 5 | HITL node | no call |
| 6 | ReportAgent | `qwen-plus` |

Estimated cost per run: **~$0.002** (0.2 cents) at standard DashScope rates.

---

## Architecture on Alibaba Cloud

```
Internet
    |
    | HTTPS (port 8000)
    v
+----------------------------------+
|   Alibaba Cloud ECS              |
|   Region: ap-southeast-1         |
|                                  |
|   FastAPI (uvicorn)              |
|   +  auth + rate limiting        |
|   +  SSE streaming               |
|   +  tool execution              |
|        |                         |
+--------|-------------------------+
         | HTTPS
         v
+----------------------------------+
|   Alibaba Cloud DashScope        |
|   dashscope-intl.aliyuncs.com    |
|                                  |
|   qwen-plus  (strong agents)     |
|   qwen-flash (worker nodes)      |
|   web_search tool                |
+----------------------------------+
```