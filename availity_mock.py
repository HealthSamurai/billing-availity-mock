"""
Standalone mock for the eligibility round trip — two fake services in one process.

Eligibility is a loop with billing in the middle, and this file impersonates both
ends of it:

    billing  ──REST or SOAP──▶  Availity, the clearinghouse                      (role 1)
    billing  ──POST webhook──▶  Eligibility ENT (platform-eligibility-service)   (role 2)

Faking both ends means a load or e2e run exercises OUR pipeline — fan-out,
mapping, completion, delivery — at full speed, without hammering the real Availity
(rate limits, cost, flakiness, and it would measure *their* throughput, not ours)
and without a real Eligibility ENT to receive the results.

The two roles share only the process, the port and /stats. Nothing else couples
them; keep it that way.

ROLE 1 — Availity, which billing calls out to.

  Both engines are mocked, because production picks per payer: SOAP is preferred
  where available (ADR-0008 — soap-engine-enabled? is true in prod, so
  RealTime-capable payers route to availity-soap, NOT availity-api).

    REST (billing.eligibility.engines.availity-api) — three calls per request:
      POST {base}/token       -> access_token
      POST {base}/coverages   -> {"id", "status"}
      GET  {base}/coverages/{id} -> coverage body | "In Progress" | error

    SOAP (billing.eligibility.engines.availity-soap) — one call, N sets:
      POST {base}  CAQH CORE envelope wrapping X12 270 -> 271

  Each 271 must echo its inbound 270 set's BHT03 into its own BHT03: that is how
  the engine matches a response to a request (x12-271/parse-response-x12 keys
  st->request-id on BHT03). Get it wrong and every response fails with "No
  response matched this request via TRN". The 271 body then drives the full
  X12 271 -> FHIR mapping, which is the heavy CPU path a perf run targets.

  Why the throughput work cares: the availity-api engine is the clearinghouse
  boundary in ADR-0007 (deferred-eligibility-throughput-optimization), where every
  request costs 1 OAuth + 1 POST + 1 GET.

ROLE 2 — Eligibility ENT mock (webhook receiver), which billing POSTs completions
to (BIL-2117). Only ENT's receiving end is mocked: the requests into billing still
come from the test, not from this file.

  The target is per request — the CoverageEligibilityRequest identifier
  `http://aidbox.billing.com/eligibility-webhook-url` — so a caller names its own
  receiver and there is no shared stream to intercept:

      POST   {base}/webhook/{slot}?contract=hhax-batch   record a delivery
      GET    {base}/webhook/{slot}                       read back + boot_id
      DELETE {base}/webhook/{slot}                       clear the slot

  `contract=hhax-batch` answers the way the real ENT does — 422 when the body
  does not fit EligibilityBatchCompletedEvent. Without that a receiver returns 200 to
  anything and reports "delivered" while ENT rejects every call, which is
  exactly how the BIL-2117 payload change went unnoticed.

  State is in memory in a single replica, so a restart looks like "no webhook
  arrived". Every read carries `boot_id`; on a change the caller re-fires through
  the `billing.eligibility/webhook-redeliver` RPC rather than reporting a failure.

Pointing the service at role 1 is a config change on the payer's ExchangeProfile
(`credentials.base-url`), NOT something a load client sends per request — so the
mock must be reachable from where the eligibility service runs (the customer
cluster). Hence: deployed as a standalone service in HS tooling infra behind a
public HTTPS endpoint.

Stdlib only, so it runs anywhere without a build: a container (the deployed form),
locally + ngrok, or a port-forwarded pod. Needs Python 3.10+.

LAYOUT. One module per role, plus the knobs they share:

    mock_config.py        tunables, boot_id, the counters /stats aggregates
    availity_rest.py      role 1a — /token, /coverages, the coverage body
    availity_soap.py      role 1b — X12 270 -> 271 in a CORE envelope
    ent_webhook_receiver.py  role 2b — delivery slots and their endpoints
    ent_webhook_contract.py  role 2a — ENT's webhook model, mirrored

This file is the only one that touches a socket: it owns routing, the request and
response plumbing, /stats and startup. Role modules take parsed input and return
(status, body), which is also what makes them readable without a server.

Endpoints with curl examples, and every AVAILITY_MOCK_* tunable: see README.md.

Run:   python availity_mock.py                 (binds 0.0.0.0:8090 by default)
Stats: GET http://<host>:8090/stats            (counters, boot_id, dupes)
"""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import availity_rest
import availity_soap
import ent_webhook_receiver
from mock_config import (_BOOT_ID, _HOST, _LATENCY_JITTER_MS, _LATENCY_MS,
                         _PENDING_PCT, _PORT, _RECOVER_AFTER, _REJECT_CODE,
                         _STARTED_AT, _TEMPLATE_PATH, _TRACK_MEMBERS,
                         _WEBHOOK_STORE_BODY, _ERROR_PCT, _counts, _lock)

_NOT_FOUND = {"detail": "not found"}


def _stats() -> dict:
    """One lock for the whole snapshot, so counters cannot skew against each
    other mid-read. Each role reports its own keys."""
    with _lock:
        stats = {"boot_id": _BOOT_ID, "started_at": _STARTED_AT}
        stats.update(availity_rest.stats_fragment())
        # Both roles can reject a caller, so this one is not either role's.
        stats["unauthorized"] = _counts["unauthorized"]
        stats.update(availity_soap.stats_fragment())
        stats.update(ent_webhook_receiver.stats_fragment())
    return stats


class _Handler(BaseHTTPRequestHandler):
    # ----- response helpers -------------------------------------------------
    def _json(self, code: int, obj) -> None:
        payload = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _xml(self, code: int, body: str) -> None:
        payload = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", "text/xml; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _read_raw(self) -> str:
        length = int(self.headers.get("Content-Length", 0) or 0)
        return self.rfile.read(length).decode("utf-8", "replace") if length else ""

    def _read_form(self) -> dict:
        # Engine sends application/x-www-form-urlencoded for both /token and /coverages.
        return {k: v[-1] for k, v in parse_qs(self._read_raw(), keep_blank_values=True).items()}

    # ----- routing ----------------------------------------------------------
    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/stats":
            self._json(200, _stats())
            return
        hook = ent_webhook_receiver.route(path)
        if hook is not None:
            slot, tail = hook
            self._json(404, _NOT_FOUND) if tail else \
                self._json(*ent_webhook_receiver.handle_get(slot))
            return
        if path.startswith("/coverages/"):
            self._json(*availity_rest.handle_get_coverage(path.rsplit("/", 1)[-1]))
            return
        self._json(200, {"status": "alive", "boot_id": _BOOT_ID})

    def do_POST(self):
        parsed = urlsplit(self.path)
        path = parsed.path
        if path == "/token":
            self._json(*availity_rest.handle_token(self._read_form()))
            return
        if path == "/coverages":
            self._json(*availity_rest.handle_post_coverages(self._read_form()))
            return
        # Must come before the SOAP fallback below, which claims every remaining
        # path it can read as XML.
        hook = ent_webhook_receiver.route(path)
        if hook is not None:
            slot, tail = hook
            if tail:
                self._json(404, _NOT_FOUND)
            else:
                self._json(*ent_webhook_receiver.handle_post(
                    slot, parse_qs(parsed.query), self.headers, self._read_raw()))
            return
        # availity-soap posts the CORE envelope to base-url root (no path
        # appended). Route anything XML/SOAP-shaped here regardless of path.
        ctype = (self.headers.get("Content-Type") or "").lower()
        body = self._read_raw()
        if "xml" in ctype or "soap" in ctype or body.lstrip().startswith("<"):
            self._xml(*availity_soap.handle(body))
        else:
            self._json(404, {"errors": [{"field": "path",
                                         "errorMessage": "not found"}]})

    def do_DELETE(self):
        hook = ent_webhook_receiver.route(urlsplit(self.path).path)
        if hook is None or hook[1]:
            self._json(404, _NOT_FOUND)
            return
        self._json(*ent_webhook_receiver.handle_delete(hook[0]))

    def log_message(self, *_args):  # silence per-request stderr noise
        pass


def main():
    server = ThreadingHTTPServer((_HOST, _PORT), _Handler)
    src = _TEMPLATE_PATH or "<built-in coverage body>"
    print(f"[availity-mock] listening on http://{_HOST}:{_PORT}  (body: {src})")
    print(f"[availity-mock] latency={_LATENCY_MS}±{_LATENCY_JITTER_MS}ms "
          f"pending={_PENDING_PCT}% error={_ERROR_PCT}% "
          f"reject_code={_REJECT_CODE} recover_after={_RECOVER_AFTER} "
          f"track_members={_TRACK_MEMBERS}")
    print(f"[availity-mock] role 1 (Availity): REST (/token,/coverages) + SOAP (X12 270->271 at /)")
    print(f"[availity-mock] point the payer ExchangeProfile credentials.base-url here")
    print(f"[availity-mock] role 2 (Eligibility ENT): webhook receiver at "
          f"http://{_HOST}:{_PORT}/webhook/<slot>?contract=hhax-batch "
          f"(store_body={_WEBHOOK_STORE_BODY})")
    print(f"[availity-mock] boot_id={_BOOT_ID}")
    print(f"[availity-mock] stats at http://{_HOST}:{_PORT}/stats")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[availity-mock] stopping")
        server.shutdown()


if __name__ == "__main__":
    main()
