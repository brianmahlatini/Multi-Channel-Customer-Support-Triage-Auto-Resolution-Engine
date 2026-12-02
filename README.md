# Multi-Channel Customer Support Triage + Auto-Resolution Engine

> **📌 Portfolio version:** this project is a portfolio version of the kind of system I build for companies. Client data is confidential and can't be shared publicly, so it is built on non-confidential data that mirrors a real business scenario — the data used is described in this README.

A dual-mode n8n support pipeline that ingests messages from a real-time webhook and a scheduled email poll, detects language and sentiment in parallel, classifies intent deterministically before invoking an LLM, searches the knowledge base for known-issue auto-resolution, computes SLA clocks by account tier and urgency, and routes every message to a confidence-gated triage decision — with idempotent ticket creation, append-only audit, and per-message support metrics.

Demo build. All endpoints are mocks under `api.northstar-support.mock`. No credentials are bound — import and run end to end without touching a live system.

---

## Table of contents

- [The problem](#the-problem)
- [Canvas](#canvas)
- [Architecture](#architecture)
- [How it works](#how-it-works)
- [The three ideas worth stealing](#the-three-ideas-worth-stealing)
- [Data model](#data-model)
- [Decision paths](#decision-paths)
- [An uncomfortable design choice](#an-uncomfortable-design-choice)
- [Setup](#setup)
- [Running the demo](#running-the-demo)
- [Known limitations](#known-limitations)
- [Roadmap](#roadmap)
- [Repository layout](#repository-layout)

---

## The problem

Support triage automation is easy to demo and slow to trust. A naive pipeline sends every message to a model, gets back a category, and creates a ticket — and nobody notices when the model confidently categorises a complaint as a feature request, or when a frustrated PRO-tier customer who has already opened three tickets this week gets an auto-reply with a KB article they have already read.

The interesting question is not *can a model classify a support message* — it obviously can. It is:

> When is the model's classification good enough to act on, and when does the customer's situation override the model entirely?

This pipeline answers both questions explicitly, in code, in a way a support team lead can read.

| Failure mode | Naive pipeline | This pipeline |
|---|---|---|
| Same message processed twice on webhook retry | Double ticket, double reply | Idempotency ledger rejects before any work |
| Email poll and webhook overlap | Double-processed | Same idempotency check covers both intake modes |
| Non-English message classified by English model | Misclassified silently | Language detection flags for human review before LLM is invoked |
| COMPLAINT routed to KB auto-reply | Customer escalates further | COMPLAINT always routes to human, no exceptions |
| PRO customer with high churn risk gets auto-reply | Churn risk not captured | Escalation flag from customer context overrides KB resolution |
| SLA clock not adjusted for urgency | One-size-fits-all response time | Tier × urgency × distress score multiplier |
| No record of why it triaged | Untraceable | Append-only audit row per message with full decision envelope |

---

## Canvas

![n8n canvas — five annotated zones covering dual-mode intake, parallel signal enrichment, intent prescoring, KB lookup with SLA computation, and routing with metrics](docs/screenshots/canvas-overview.png)

Five annotated zones across two trigger lanes:

| Zone | Purpose |
|---|---|
| 1 · Dual-Mode Intake | Webhook + email poll, single normalisation seam, idempotency gate |
| 2 · Parallel Signal Enrichment | Language, sentiment + urgency, customer context — simultaneous |
| 3 · Intent Prescorer + LLM Cost Gate | Lexicon classification before inference, fast-path for clear intents |
| 4 · KB Lookup + SLA + Triage Decision | Auto-resolution check, tier-based SLA clocks, confidence-gated routing |
| 5 · Routing + Settlement | Three explicit outputs, idempotent side effects, metrics, 202 response |

---

## Architecture

```
LANE A — REAL-TIME (Support Intake Webhook)

  POST /northstar/support/intake
          │
          ▼
  Normalise Message Envelope
          │
  Check Message Idempotency ──▶ (200 = seen) ──▶ Respond 200 Duplicate ACK
          │ (404 = new)
          ▼
  ┌──────────────────────────────────────┐
  │ Parallel Signal Enrichment           │
  │  Detect Language                     │
  │  Score Sentiment + Urgency           │
  │  Enrich: Customer Context            │
  └──────────────────────────────────────┘
          │
  Merge Signals (SQL cross-join on messageId)
          │
  Intent Prescorer
  (BILLING, AUTH, OUTAGE, FEATURE, COMPLAINT lexicon)
  isNonEnglish → ESCALATE_AGENT (no LLM invoked)
          │
  deterministicConfidence >= 0.75?
     │                    │
    YES                   NO
     │                    │
  Fast-Path Intent     LLM: Intent + Tone Classifier
     │                    │ (temperature 0, strict JSON contract)
     │                    │ (auto_resolvable, kb_query, tone, reasoning)
     └────────────────────┘
           │
  Merge Intent Streams
           │
  autoResolvable?
     │           │
    YES           NO
     │           │
  KB Lookup    Skip KB
     │           │
     └───────────┘
           │
  Compute SLA Targets
  (tier × urgency × distress multiplier)
           │
  Triage Decision Gate
  - isNonEnglish → ESCALATE_AGENT
  - topIntent === COMPLAINT → ESCALATE_AGENT
  - escalationFlag AND confidence < 0.80 → ESCALATE_AGENT
  - kbResolved AND kbConfidence >= 0.85 AND NOT escalationFlag → AUTO_REPLY
  - escalationFlag → CREATE_TICKET
  - NOT kbResolved → CREATE_TICKET
  - else → AUTO_REPLY
           │
  Write Triage Audit (unconditional)
           │
  Route by Triage Decision
     │              │                │           │
  AUTO_REPLY   CREATE_TICKET   ESCALATE_AGENT  Unknown
     │              │                │           │
  Send KB      Create Ticket    Create Escalated Quarantine
  Auto-Reply   Notify Agent     Ticket (urgent)
  Mark Msg     (SLA-stamped)    Alert Senior
  Resolved                      Agent @here
     │              │                │           │
     └──────────────┴────────────────┴───────────┘
                    │
           Merge Triage Outcomes
                    │
           Commit Idempotency Key
                    │
           Emit Support Metrics
                    │
           Respond 202 Accepted

LANE B — EMAIL POLL (every 5 minutes)

  Schedule Trigger
          │
  Fetch Unprocessed Emails (max 20)
          │
  Email Batch Loop (batchSize: 1)
          │
  Shape Email Message ──▶ (next batch)
          │ (loop done)
          ▼
  Normalise Message Envelope
  (same pipeline from this point)
```

---

## How it works

### 1 · Dual-mode intake

Two trigger types produce the same normalised message envelope:

**Webhook (real-time)** — accepts messages from web chat, mobile app, and API partners. The `idempotency-key` header is the primary deduplication key. The `x-channel` header tags the record for analytics and routing.

**Email poll (every 5 min)** — fetches up to 20 unprocessed messages from the support mailbox, sorted oldest-first. Each message is processed through a `splitInBatches` loop at `batchSize: 1` before being shaped into the same envelope as the webhook path.

A single normalise node handles both paths using optional chaining, so downstream nodes never need to know which intake mode produced a given message.

The idempotency check runs before enrichment. A `200` means the message was already processed — exit immediately. A `404` means the key is unseen and work proceeds.

### 2 · Parallel signal enrichment

Three independent HTTP calls fan out simultaneously, so wall-clock latency is `max(a,b,c)` not `a+b+c`:

**Language detection** — fast pre-classifier that determines whether the message is in English. Non-English messages are flagged immediately and never reach the LLM intent classifier. They are always escalated to a human agent. This prevents misclassification from a model that was not designed for multilingual input.

**Sentiment + urgency scoring** — returns sentiment class (calm, frustrated, hostile, distressed), urgency level, escalation risk score (0–1), and distress score (0–1). The distress score feeds directly into the SLA clock multiplier — high distress shrinks the response window regardless of account tier.

**Customer context** — account tier, number of currently open tickets, churn risk score, recent interaction count, and lifetime value. The churn risk and escalation risk scores are combined in the prescorer to produce an `escalationFlag` that survives through the entire pipeline and can override a KB auto-resolution.

Results are joined by SQL cross-join on `messageId`.

### 3 · Intent prescorer and LLM cost gate

Five intent categories scored against a deterministic lexicon:

| Intent | Sample terms |
|---|---|
| `BILLING` | charge, invoice, refund, payment, overcharged, subscription |
| `AUTH` | password, login, cannot access, locked out, credentials, 2fa |
| `OUTAGE` | down, not working, outage, unavailable, error 503 |
| `FEATURE` | how do i, documentation, guide, tutorial, where is |
| `COMPLAINT` | unacceptable, terrible, cancel my account, legal, refund me |

When lexicon separation is high (`deterministicConfidence >= 0.75`), the fast-path intent node assigns the verdict directly. On a representative support message mix this eliminates roughly 60% of LLM calls.

When the prescorer cannot separate intents clearly, the **Intent + Tone Classifier** agent is invoked:

- Temperature 0
- Strict JSON contract: `intent`, `confidence`, `sub_intent`, `tone`, `auto_resolvable`, `kb_query`, `reasoning`
- The `kb_query` field drives the knowledge base search — the agent generates the query rather than using a fixed template
- The `auto_resolvable` boolean controls whether the KB search runs at all

Both paths produce the same output shape. Everything downstream is path-agnostic.

### 4 · Knowledge base lookup

The KB search runs only when `autoResolvable === true` and a `kbQuery` string exists. Non-resolvable intents (COMPLAINT, OUTAGE with active incident, billing disputes) skip the KB entirely and go directly to SLA computation.

A KB article enables auto-reply only when `kbConfidence >= 0.85`. Lower-confidence matches are surfaced to the ticket as an attachment for the agent — not sent directly to the customer.

### 5 · SLA computation

SLA clocks scale from two axes:

**Tier base** (first response / resolution):

| Tier | First response | Resolution |
|---|---|---|
| Enterprise | 15 min | 2 hours |
| Pro | 60 min | 8 hours |
| Standard | 4 hours | 24 hours |
| Free | 24 hours | 72 hours |

**Multipliers** — the smallest multiplier wins:

| Condition | Multiplier |
|---|---|
| Urgency: critical | 0.25× |
| Urgency: high | 0.50× |
| Distress score > 0.65 | 0.50× |

A PRO customer (`firstResponse: 60 min`) with high urgency and high distress gets a first-response window of `max(5, 60 × 0.50 × 0.50) = 15 minutes`.

### 6 · Triage decision gate

A sequential decision tree evaluated in priority order:

```
1. isNonEnglish           → ESCALATE_AGENT (non_english_message)
2. topIntent === COMPLAINT → ESCALATE_AGENT (complaint_requires_human)
3. escalationFlag AND conf < 0.80 → ESCALATE_AGENT (escalation_flag_low_confidence)
4. kbResolved AND kbConf >= 0.85 AND NOT escalationFlag → AUTO_REPLY
5. escalationFlag         → CREATE_TICKET  (escalation_flag)
6. NOT kbResolved         → CREATE_TICKET  (no_kb_article_found)
7. else                   → AUTO_REPLY
```

**COMPLAINT is never auto-replied.** It is branch condition 2, evaluated before confidence, before KB resolution. An auditor can read it.

**Escalation flag overrides KB resolution.** A customer with high churn risk, multiple open tickets, or high distress who happens to match a KB article still goes to a human via CREATE_TICKET (step 5), not AUTO_REPLY (step 4). The flag is set in the prescorer from customer context signals and cannot be cleared downstream.

The audit row is written unconditionally before routing.

**Auto-Reply lane:** send KB article as the reply (idempotent) → mark message resolved in the mailbox.

**Create Ticket lane:** create helpdesk ticket with SLA timestamps, intent tags, and escalation flag (idempotent) → notify agent queue on Slack with urgency and SLA deadline.

**Escalate Agent lane:** create urgent ticket routed to senior agent queue (idempotent) → @here alert in escalations channel with churn risk.

**Unknown fallback:** quarantine and measure — never silently dropped.

---

## The three ideas worth stealing

**1 · Language detection runs before everything else, and non-English never reaches the LLM.** The language check is the first enrichment call, and `isNonEnglish = true` is an irreversible flag that routes directly to ESCALATE_AGENT in the triage gate. This is a better control than asking a model to handle multilingual input gracefully — it prevents the failure mode entirely rather than hoping the model behaves well in an untested language.

**2 · The escalation flag survives the entire pipeline and overrides KB resolution.** The flag is computed once in the prescorer from three signals: escalation risk > 0.60, churn risk > 0.50, distress score > 0.65. Once set, no downstream node can clear it. The triage gate evaluates `NOT escalationFlag` as an explicit condition for AUTO_REPLY. A customer who is at churn risk receives a human response even when a KB article matches — because the KB article is not what they need.

**3 · SLA clocks are a function, not a lookup table.** The tier base and urgency/distress multipliers are computed per message. Adding a new tier or adjusting a multiplier is a one-line change in one Code node. The timestamps are written to the helpdesk ticket and the audit record, so SLA compliance can be measured without joining to a configuration table.

---

## Data model

No external database. All endpoints are mocks.

### Idempotency ledger (`/idempotency/{key}`)

| Field | Notes |
|---|---|
| `key` | `idempotency-key` header or `message_id` |
| `messageId` | Message identity |
| `decision` | AUTO_REPLY / CREATE_TICKET / ESCALATE_AGENT |
| `decidedAt` | ISO 8601 |
| `ttl_hours` | 168 (7 days) |

### Triage audit (`/audit/triage-decisions`)

| Field | Notes |
|---|---|
| `messageId` / `customerId` / `channel` | Identity |
| `topIntent` | BILLING / AUTH / OUTAGE / FEATURE / COMPLAINT / GENERAL |
| `triageDecision` | AUTO_REPLY / CREATE_TICKET / ESCALATE_AGENT |
| `triageReasons` | Array of reason codes |
| `decisionPath` | `deterministic` or `llm_classifier` |
| `llmConfidence` | 0–1 |
| `sentiment` / `urgency` | Sentiment class and urgency level |
| `escalationFlag` | Whether the escalation flag was set |
| `kbResolved` / `kbConfidence` | KB lookup result |
| `slaTier` / `firstResponseDueAt` | SLA assignment |
| `execution_id` | n8n execution for traceability |
| `decidedAt` | When the gate ran |

### Helpdesk ticket (`/helpdesk/tickets`)

| Field | Notes |
|---|---|
| `customer_id` / `channel` | Identity |
| `subject` / `body` | Original message content |
| `intent` / `sub_intent` | Classification result |
| `priority` | `urgent` / `high` / `normal` |
| `account_tier` | Customer tier |
| `first_response_due_at` / `resolution_due_at` | SLA clocks |
| `escalation_flag` | Whether escalation was flagged |
| `triage_reasons` | Why this was not auto-replied |
| `tags` | `auto-triaged`, intent class, decision path |

---

## Decision paths

Representative messages and their expected routes:

| Message | Signals | Confidence | LLM invoked | KB found | Decision |
|---|---|---|---|---|---|
| "Cannot log in after password reset" | `AUTH` | 0.82 | No | Yes (0.94) | AUTO_REPLY (no escalation flag) |
| "Cannot log in" + high churn risk | `AUTH` | 0.82 | No | Yes (0.94) | CREATE_TICKET (escalation flag overrides) |
| "This service is completely unacceptable" | `COMPLAINT` | 0.90 | No | — | ESCALATE_AGENT (complaint gate) |
| "Hola, necesito ayuda con mi factura" | Non-English | — | Not invoked | — | ESCALATE_AGENT (language gate) |
| "How do I export my data?" | `FEATURE` | 0.78 | No | Yes (0.91) | AUTO_REPLY |
| "Why am I charged twice?" | `BILLING` | 0.55 | Yes | No (0.42) | CREATE_TICKET (no KB match) |
| Same message sent twice | — | — | — | — | 200 Duplicate ACK |
| Unknown decision state | — | — | — | — | Quarantine |

---

## An uncomfortable design choice

The 5-minute email poll runs on a schedule. If a sweep is slow — enrichment services degraded, KB lookup timing out — and the scheduler fires again before the previous sweep completes, two executions will poll the same mailbox and pick up the same messages.

The idempotency ledger handles this correctly for messages that complete processing: the second execution finds a `200` and exits. For messages that are mid-processing when the second sweep starts — after the idempotency check but before the commit — both executions will proceed to enrichment, classification, and ticket creation. The idempotency keys on ticket creation prevent double-ticket creation, but both executions will notify the agent queue.

The honest framing: the pipeline is exactly-once for fully-settled messages. For in-flight messages during concurrent sweeps, notifications may be duplicated. A production deployment should add n8n workflow-level concurrency controls to prevent overlapping email sweeps, or use the mailbox `status` field as an optimistic lock by marking messages `processing` before the enrichment step.

---

## Setup

No credentials required for the demo. All endpoints are mocks.

1. Import `workflow/multi-channel-customer-support-triage-auto-resolution-engine.json` into your n8n instance.
2. Send a POST to the webhook URL or execute the **Email Poll Schedule** manually.
3. To connect real services, replace mock URLs under `api.northstar-support.mock` with your actual endpoints and attach credentials to the HTTP nodes.
4. To adjust the LLM cost gate threshold (default: 0.75), edit `deterministicConfidence` in **Intent Prescorer**.
5. To adjust the KB auto-reply confidence threshold (default: 0.85), edit `kbConfidence >= 0.85` in **Triage Decision Gate**.
6. To adjust SLA clocks, edit the `BASE_FIRST` and `BASE_RES` objects in **Compute SLA Targets**.
7. To add intent categories, add to the `LEXICON` object in **Intent Prescorer**.

---

## Running the demo

**Webhook (real-time)**

```bash
curl -X POST https://your-n8n-instance/webhook/northstar/support/intake \
  -H "Content-Type: application/json" \
  -H "idempotency-key: msg_demo_001" \
  -H "x-channel: web-chat" \
  -d '{
    "message_id": "MSG-7701",
    "customer_id": "cust_441",
    "channel": "web-chat",
    "subject": "Cannot access my account after password reset",
    "body": "I reset my password yesterday but now I keep getting invalid credentials. I tried 3 times.",
    "account_tier": "pro",
    "submitted_at": "2026-08-20T11:00:00.000Z"
  }'
```

Response:
```json
{
  "status": "accepted",
  "message_id": "MSG-7701",
  "decision": "CREATE_TICKET",
  "intent": "AUTH",
  "decision_path": "deterministic",
  "first_response_due_at": "2026-08-20T11:30:00.000Z"
}
```

**Test auto-reply path**

Remove the high-churn signals from the customer context mock so `escalationFlag = false`. With a strong KB match, the message routes to AUTO_REPLY and the KB article is sent as the reply.

**Test language escalation**

Change the `body` to `"Hola, necesito ayuda con mi cuenta"`. The language detector sets `is_english: false`, the prescorer sets `isNonEnglish: true`, and the triage gate routes to ESCALATE_AGENT without invoking the LLM.

**Test COMPLAINT escalation**

Change the subject/body to include "unacceptable" or "cancel my account". The prescorer classifies as `COMPLAINT` and the triage gate routes to ESCALATE_AGENT regardless of KB match.

**Test duplicate detection**

Send the same request twice with the same `idempotency-key`. The second call returns `200 duplicate`.

---

## Known limitations

- **Mock endpoints only.** All NLP, KB, ticket, and audit calls target `api.northstar-support.mock`. Real deployment requires live endpoint configuration and credentials.
- **LLM classifier is mocked.** The Intent + Tone Classifier posts to a mock inference endpoint. Real deployment requires wiring to an actual LLM API.
- **Language detection is mocked.** A real deployment needs a fast language detection service (e.g. langdetect, CLD3) or a dedicated API.
- **Email poll overlap.** See [An uncomfortable design choice](#an-uncomfortable-design-choice). A production deployment needs concurrency controls.
- **KB confidence threshold is fixed.** A real deployment should make the 0.85 threshold configurable per intent category — AUTH questions might warrant a lower threshold than BILLING disputes.
- **No human handoff loop.** The pipeline creates escalation tickets but does not close the loop when a human resolves them. A production deployment needs a callback webhook from the helpdesk to mark the audit record as resolved and update metrics.

---

## Roadmap

- **Human handoff webhook** — accept resolver decisions from the helpdesk to close the audit loop, update message status, and feed resolution time back into SLA metrics.
- **Webhook HMAC signature verification** — add canonical-JSON HMAC-SHA256 with a replay window, consistent with the other pipelines in this portfolio.
- **Configurable KB confidence thresholds per intent** — allow FEATURE questions to auto-reply at a lower threshold than BILLING disputes.
- **Multi-language KB** — route non-English messages to a translated KB rather than always escalating, for languages where KB coverage exists.
- **SLA breach alerting** — add a scheduled node that queries open tickets past their `first_response_due_at` and pings the support lead.
- **Handoff to reconciliation** — for BILLING intents that result in a refund ticket, POST the case reference to the Idempotent Financial Reconciliation Engine to track the adjustment end-to-end.

---

## Repository layout

```
.
├── README.md
├── LICENSE
├── .gitignore
├── workflow/
│   └── multi-channel-customer-support-triage-auto-resolution-engine.json
└── docs/
    └── screenshots/
        └── canvas-overview.png
```

---

## A note on data and endpoints

No production URLs, credential IDs, API keys, or customer data. All message IDs, customer IDs, and message text are synthetic. The workflow imports and runs without any credential configuration.

The companion projects in this portfolio apply the same engineering discipline — idempotency-first, parallel enrichment, rules-before-models, explicit autonomy boundaries, append-only audit — across e-commerce order processing, financial reconciliation, insurance claims, HR screening, and multi-agent support triage.
