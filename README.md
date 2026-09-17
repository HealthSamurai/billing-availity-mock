# Main flow

Systems in the flow:

- **Eligibility ENT (Enterprise)** — the client-facing interface plus its backend
  (platform-eligibility-service). It calls our **Billing Eligibility Engine** and
  receives a webhook when results are ready.
- **Billing Eligibility Engine** — processes the request and sends eligibility
  requests to a **Clearing House** (two of them: **Availity** and **Innovalon**).

This service started as an Availity mock, since every real Availity request costs
money. It now also mocks **Eligibility ENT's** webhook receiver, so an e2e run
checks the whole loop:

| Role | Mocked system | What is mocked |
|---|---|---|
| 1 | Clearing House — **Availity** | REST + SOAP, billing → Availity (Innovalon is not mocked) |
| 2 | **Eligibility ENT mock (webhook receiver)** | only ENT's receiving end, billing → ENT webhook. Requests into billing still come from the test |

# billing-availity-mock

Standalone mock of the **Availity Coverage API**, used to stand in for the real
clearinghouse during Eligibility load/capacity runs. The eligibility pipeline
(fan-out, mapping, completion, webhooks) runs for real at full speed without
hitting — or measuring — the real Availity.

It mocks **both** eligibility engines, so a load run exercises whichever channel
production routes a payer to:

- **REST** (`billing.eligibility.engines.availity-api`) — three calls:
  `POST /token`, `POST /coverages`, `GET /coverages/{id}` → mapping-valid JSON
  coverage body.
- **SOAP** (`billing.eligibility.engines.availity-soap`) — one CAQH CORE call to
  the base URL: a SOAP envelope carrying an X12 **270** (1..N transaction sets) in,
  a SOAP envelope carrying a matching X12 **271** out. This is the channel
  production prefers (ADR-0008: `soap-engine-enabled?` is true, so RealTime-capable
  payers route to SOAP), and it drives the heavier X12 270→271 mapping path.

> **SOAP matching:** each 271 transaction set echoes the inbound 270 set's `BHT03`
> into its own `BHT03`. That is exactly how the engine matches a 271 back to its
> request (`x12-271/parse-response-x12` keys `st->request-id` on `BHT03`). The 271
> body is the proven-good fixture from the billing repo
> (`engines/availity_soap/x12_271_test.clj`) with only element values substituted
> in place, so it parses cleanly into a `CoverageEligibilityResponse`.

Why it lives in its own repo: the eligibility service runs in the **customer's
cluster**, while this mock runs in **HS tooling infra**. Keeping it standalone
(stdlib-only single file, no test-suite coupling) means the deployed service is
stable and nothing in the e2e/load repo touches it.

## Image

CI (`.github/workflows/build.yml`) builds and pushes to
`ghcr.io/healthsamurai/billing-availity-mock` on every push to `main`.

> After the first publish, set the GHCR package visibility to **public** (or wire
> an imagePullSecret in the cluster) so the GitOps cluster can pull it.

## Layout

The mock impersonates **two** systems, one per side of the eligibility loop, and
the files follow that split rather than the technical layers:

| File | Role |
|---|---|
| `availity_mock.py` | entry point: routing, request/response plumbing, `/stats`, startup — the only module that touches a socket |
| `mock_config.py` | tunables, `boot_id`, the counters `/stats` aggregates |
| `availity_rest.py` | **role 1a** — Availity over REST: `/token`, `/coverages`, the coverage body |
| `availity_soap.py` | **role 1b** — Availity over SOAP: X12 270 → 271 in a CORE envelope |
| `ent_webhook_receiver.py` | **role 2b** — Eligibility ENT mock (webhook receiver): delivery slots and their endpoints |
| `ent_webhook_contract.py` | **role 2a** — ENT's pydantic webhook model, mirrored. Diff this when their schema changes |

Role modules take parsed input and return `(status, body)`, so each reads without
a server in the way. The two roles share only the process, the port and `/stats`.

## Deploy

Deployed via Flux from
[`billing-tools-gitops`](https://github.com/HealthSamurai/billing-tools-gitops)
under `gitops/apps/tools/availity-mock/` — a Deployment + ClusterIP Service +
HTTPS Ingress at `https://availity-mock.billing.health-samurai.io`.

Wire the eligibility payer's ExchangeProfile `credentials.base-url` to that URL
(no path, no trailing slash). The REST engine appends `/token`, `/coverages`,
`/coverages/{id}`; the SOAP engine POSTs the CORE envelope to the base URL root.
Both share one service — the same `base-url` works for either engine, so you do
not need to know in advance which channel a payer routes to.

## Run locally

```bash
python availity_mock.py            # binds 0.0.0.0:8090
curl -s localhost:8090/            # health
curl -s localhost:8090/stats       # call counters (REST + SOAP)

# SOAP: POST a CAQH CORE envelope wrapping an X12 270 to the base URL root.
# The mock returns a CORE envelope wrapping a matching X12 271 (BHT03 echoed).
curl -s -X POST localhost:8090/ -H 'Content-Type: text/xml' --data-binary @core-270.xml
```

## Eligibility ENT mock — webhook receiver (BIL-2117)

The return leg. Everything above is billing calling the clearinghouse; this is
billing calling **Eligibility ENT** once results are ready.

The target is per request — the `CoverageEligibilityRequest` identifier
`http://aidbox.billing.com/eligibility-webhook-url` — so a test names its own
receiver rather than intercepting anyone's traffic. There is no shared webhook
stream to subscribe to.

| | |
|---|---|
| `POST /webhook/{slot}?contract=hhax-batch` | record a delivery → `200` accepted / `422` rejected |
| `GET /webhook/{slot}` | read deliveries back, with `boot_id` |
| `DELETE /webhook/{slot}` | clear the slot |

`{slot}` is any `[A-Za-z0-9._-]` token the test picks, so concurrent runs never
read each other's deliveries.

### The contract check is the point

`contract=hhax-batch` validates the body exactly as ENT does —
`EligibilityBatchCompletedEvent` in platform-eligibility-service, the body type of
`POST /eligibility_service/v1/eligibility-bundle-event`:

```json
{"event": "...", "timestamp": "...", "data": {"batch-id": "...", "tenant-id": "..."}}
```

All three fields are required, so a missing `data` alone is a 422.

Without this, a receiver answers 200 to anything and reports "delivered" while
ENT rejects every call. That is how the BIL-2117 payload change went
unnoticed: it flattened the body to `{event, delivery-id, timestamp, batch-id}`,
ENT's model rejected it with 422, and billing classifies every 4xx except
429 as permanent — so each webhook settled `failed` on attempt 1, with no retry,
under a ticket titled "Guarantee delivery".

The validator is hand-rolled so this file stays stdlib-only. It mirrors the model's
verdict, not the service's wire format: `EligibilityBatchData` aliases both ids and
sets no `populate_by_name`, so `batch-id`/`tenant-id` are the only accepted spellings
and extras are ignored. The 422 body here is the raw pydantic shape; the real service
rewraps it (`{"errors": [...]}`) via its own `RequestValidationError` handler. billing
reads only the status code (`http.clj` `classify-status`), so the verdict is what has
to match — but do not assert on the error body as if it came from ENT.

### Restarts look like missing webhooks

State is in memory in a single replica and the mock is redeployed often. A restarted
pod is indistinguishable from "the webhook never arrived" — the same empty slot
either way, on the one signal the test exists to watch.

So every read carries `boot_id`. Read it before the run and again with the
results:

| `boot_id` | delivery | meaning |
|---|---|---|
| unchanged | present | pass |
| unchanged | absent | **real failure** |
| changed | absent | the attempt died with the state — re-deliver, do not report red |

Nothing is persisted here, because it does not have to be: billing keeps the
delivery row, and its id is deterministic — `webhook-batch-{batch-id}` or
`webhook-request-{request-id}`. On a changed `boot_id` the caller re-fires that id
through the `billing.eligibility/webhook-redeliver` RPC and the POST lands in
seconds. Waiting for billing's own retry instead would cost 5 minutes (`base-delay-ms
300000`), which is why the mock has to be asked rather than waited on.

Reading a slot also keeps it alive, so the idle sweep never drops a slot a test is
polling.

`GET /stats` carries `boot_id` too, which also tells a load run whether its counters
span a restart.

### PHI

The pre-BIL-2117 individual event carries a whole `CoverageEligibilityResponse`
in `data`. `AVAILITY_MOCK_WEBHOOK_STORE_BODY` defaults to `summary`: key names,
ids and sizes, no values — enough to assert the contract, and it keeps bodies out
of memory and test logs. `full` opts into storing them; `none` keeps only headers
and size. `Authorization` is always recorded as presence plus scheme, never the
token.

## Tunables (env)

| Var | Effect |
|---|---|
| `AVAILITY_MOCK_HOST` / `AVAILITY_MOCK_PORT` | bind address (default `0.0.0.0:8090`) |
| `AVAILITY_MOCK_LATENCY_MS` / `_LATENCY_JITTER_MS` | mimic Availity round-trip per call |
| `AVAILITY_MOCK_PENDING_PCT` | % of GETs that return `In Progress` → poll/retry path |
| `AVAILITY_MOCK_ERROR_PCT` | % of submits that fail → failure path |
| `AVAILITY_MOCK_REJECT_CODE` | AAA03 reject reason code for an errored SOAP set (default `79`). Set `42` to drive the code-42 transient-retry path (BIL-2067) |
| `AVAILITY_MOCK_RECOVER_AFTER` | `N>0`: reject a member's first N submits (with `REJECT_CODE`) then succeed, so a code-42 retry actually recovers instead of only exhausting. Keyed by memberId; `0` = disabled |
| `AVAILITY_MOCK_TEMPLATE` | path to a JSON coverage body to return instead of the built-in one |
| `AVAILITY_MOCK_CLIENT_ID` / `_CLIENT_SECRET` | if set, `/token` rejects other credentials (401) |
| `AVAILITY_MOCK_TRACK_MEMBERS` | `1` to count `POST /coverages` per memberId → `/stats` surfaces duplicate clearinghouse submits |
| `AVAILITY_MOCK_SOAP_USERNAME` / `_PASSWORD` | if set, the SOAP WSSE UsernameToken must match or the mock returns a SOAP fault |
| `AVAILITY_MOCK_WEBHOOK_STORE_BODY` | what a webhook record keeps of the body: `summary` (default, key names + ids, no values), `full` (also the parsed body — PHI), `none` (headers and size only) |
| `AVAILITY_MOCK_WEBHOOK_MAX_SLOTS` | slot cap, LRU-evicted (default `200`) |
| `AVAILITY_MOCK_WEBHOOK_MAX_PER_SLOT` | records kept per slot; `total` still counts every delivery (default `50`) |
| `AVAILITY_MOCK_WEBHOOK_SLOT_TTL_S` | idle slot expiry, `0` disables (default `3600`) |

`AVAILITY_MOCK_LATENCY_MS`, `_ERROR_PCT` apply to SOAP too (`_ERROR_PCT` swaps in an
`AAA*N*` subscriber rejection per transaction set → engine `x12-response-rejected`
→ per-request validation error). The AAA03 reason code is `REJECT_CODE`; code `42`
("Unable to Respond at Current Time") is the transient condition the engine
auto-retries (BIL-2067) rather than failing. Code 42 is a SOAP/X12-271 (AAA)
concept only — the REST error body carries `field`/`errorMessage` with no numeric
code, so use the SOAP channel to reproduce it. `PENDING_PCT` is REST-only — SOAP is
synchronous real-time (the engine never polls it).

To exercise BIL-2067 end-to-end: point a RealTime-capable payer (SOAP) at the mock
and either `AVAILITY_MOCK_ERROR_PCT=100 AVAILITY_MOCK_REJECT_CODE=42` (every request
retries then exhausts to terminal `failed` after `max-attempts`), or
`AVAILITY_MOCK_REJECT_CODE=42 AVAILITY_MOCK_RECOVER_AFTER=2` (each request gets 42
twice, then succeeds — verifying the re-queue + backoff + eventual success). With
`RECOVER_AFTER` on, `/stats` reports `members_in_retry` / `members_recovered`.

`GET /stats` reports call counts (sanity-check that OAuth caching keeps
`token_requests` ≪ `coverages_posts`) and, with member tracking on and
`PENDING_PCT=0`, validates **≤1 clearinghouse submit per request**.
