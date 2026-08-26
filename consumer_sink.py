"""Role 2b — the eligibility consumer as a receiver (BIL-2117).

The other end of the eligibility loop. Billing POSTs "the results are ready"
to the URL carried on the CoverageEligibilityRequest identifier
`http://aidbox.billing.com/eligibility-webhook-url` — per request, so a test
names its own receiver rather than intercepting anyone else's traffic:

    https://<mock>/webhook/<slot>?contract=hhax-batch

The slot is part of the URL the test chose, so concurrent runs never read each
other's deliveries and cleanup is per-slot.

WHY THE CONTRACT CHECK EXISTS. A sink that records the POST and answers 200 to
anything would have stayed green through the exact incident this is built for.
BIL-2117 changed the wire format from
    {event, timestamp, data: {batch-id, tenant-id}}          (what ships today)
to a flat
    {event, delivery-id, timestamp, batch-id}                (BIL-2117)
dropping the `data` wrapper and `tenant-id`. The consumer types that body as a
pydantic model, so FastAPI answered 422; billing classifies every 4xx except
429 as permanent (billing/src/billing/http.clj), so each webhook settled
`failed` on attempt 1 with no retry. Delivery kept working from billing's side
and the consumer received nothing.

So "delivered" has to mean "the consumer accepted it", and the sink has to
answer the way the consumer does.

Handlers return (status, body); availity_mock owns the socket.
"""

import json
import re
import time
from datetime import datetime, timezone

import consumer_contract
from mock_config import (_BOOT_ID, _STARTED_AT, _WEBHOOK_MAX_PER_SLOT,
                         _WEBHOOK_MAX_SLOTS, _WEBHOOK_SLOT_TTL_S,
                         _WEBHOOK_STORE_BODY, _counts, _lock)

_SLOT_RE = re.compile(r"[A-Za-z0-9._-]{1,128}")

_CONTRACTS = ("hhax-batch",)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")



_slots = {}                   # webhook slot -> {total, records, touched}

def _summarize(body, body_bytes: int) -> dict:
    """PHI-conscious projection of a delivery body.

    The pre-BIL-2117 individual event puts the whole CoverageEligibilityResponse
    in `data`, so keeping bodies wholesale is both a PHI question and an OOM risk
    at a 256Mi limit — and an OOM restart is exactly the state loss the boot_id
    exists to flag. Key *names* are not PHI and are what a contract assertion
    needs (`top_level_keys` alone separates the two wire formats), so the default
    keeps the shape and drops the values."""
    out = {"body_bytes": body_bytes, "top_level_keys": None, "data_keys": None,
           "event": None, "delivery_id": None, "request_id": None,
           "batch_id": None, "tenant_id": None,
           "data_resource_type": None, "data_id": None}
    if not isinstance(body, dict):
        return out
    out["top_level_keys"] = sorted(body)
    out["event"] = body.get("event")
    out["delivery_id"] = body.get("delivery-id")
    out["request_id"] = body.get("request-id")
    out["batch_id"] = body.get("batch-id")
    out["tenant_id"] = body.get("tenant-id")
    data = body.get("data")
    if isinstance(data, dict):
        out["data_keys"] = sorted(data)
        out["data_resource_type"] = data.get("resourceType")
        out["data_id"] = data.get("id")
        # Pre-BIL-2117 nests the ids under `data`; BIL-2117 puts them top level.
        for alias, key in (("request-id", "request_id"), ("batch-id", "batch_id"),
                           ("tenant-id", "tenant_id")):
            if out[key] is None:
                out[key] = data.get(alias)
    return out


def _touch_slot(slot: str) -> dict:
    """Slot state, created on demand. Evicts expired slots and, at the cap, the
    least recently touched one — the sink must stay bounded in memory. Caller
    holds _lock."""
    now = time.time()
    if _WEBHOOK_SLOT_TTL_S > 0:
        for stale in [k for k, v in _slots.items()
                      if k != slot and now - v["touched"] > _WEBHOOK_SLOT_TTL_S]:
            del _slots[stale]
    st = _slots.get(slot)
    if st is None:
        while _slots and len(_slots) >= _WEBHOOK_MAX_SLOTS:
            del _slots[min(_slots, key=lambda k: _slots[k]["touched"])]
        st = {"total": 0, "records": [], "touched": now}
        _slots[slot] = st
    st["touched"] = now
    return st



def route(path: str):
    """`/webhook/{slot}` -> (slot, []). None when this is not a sink path;
    a non-empty tail is the caller's problem (404)."""
    parts = [p for p in path.split("/") if p]
    if len(parts) < 2 or parts[0] != "webhook":
        return None
    if not _SLOT_RE.fullmatch(parts[1]):
        return None
    return parts[1], parts[2:]


def handle_post(slot: str, query: dict, headers, raw: str):
    body_bytes = int(headers.get("Content-Length", 0) or 0)
    try:
        body = json.loads(raw) if raw.strip() else None
        parse_ok = True
    except ValueError:
        body, parse_ok = None, False

    contract = (query.get("contract") or [""])[-1].strip()
    errors = consumer_contract.validate(contract, body, parse_ok) if contract else []
    status = 422 if errors else 200

    with _lock:
        st = _touch_slot(slot)
        auth = headers.get("Authorization")
        record = {
            "seq": st["total"] + 1,
            "received_at": _now_iso(),
            "contract": contract or None,
            # None = nothing was checked. A test that means to verify the
            # contract asserts this is True, so forgetting ?contract= fails
            # rather than passing quietly.
            "contract_ok": None if not contract else not errors,
            "validation_errors": errors or None,
            "responded": status,
            "content_type": headers.get("Content-Type"),
            "idempotency_key": headers.get("Idempotency-Key"),
            # Presence only — the bearer token itself never enters the
            # record or the test log.
            "has_authorization": auth is not None,
            "authorization_scheme": (auth.split(" ")[0] if auth else None),
        }
        if _WEBHOOK_STORE_BODY == "none":
            record["body_bytes"] = body_bytes
        else:
            record.update(_summarize(body, body_bytes))
            if _WEBHOOK_STORE_BODY == "full" and parse_ok:
                record["body"] = body

        st["total"] += 1
        st["records"].append(record)
        # `del records[:-0]` is a no-op, so a 0 cap has to be spelled out —
        # otherwise "keep nothing" silently becomes "keep everything".
        if _WEBHOOK_MAX_PER_SLOT <= 0:
            st["records"].clear()
        elif len(st["records"]) > _WEBHOOK_MAX_PER_SLOT:
            del st["records"][:-_WEBHOOK_MAX_PER_SLOT]
        _counts["webhook_received"] += 1
        if errors:
            _counts["webhook_rejected"] += 1

    if errors:
        return 422, {"detail": errors}
    # Shape the consumer returns on the happy path.
    return 200, {"message": "POST successful", "slot": slot, "seq": record["seq"]}


def handle_get(slot: str):
    with _lock:
        st = _slots.get(slot)
        # A read is proof the slot is still in use. Without this the idle
        # sweep in _touch_slot can drop a slot a test is polling, and the
        # empty slot that comes back is indistinguishable from "the webhook
        # never arrived" — on an unchanged boot_id, which reads as a real
        # failure.
        if st is not None:
            st["touched"] = time.time()
        return 200, {
            "boot_id": _BOOT_ID,
            "started_at": _STARTED_AT,
            "slot": slot,
            "exists": st is not None,
            "total": st["total"] if st else 0,
            "stored": len(st["records"]) if st else 0,
            "deliveries": list(st["records"]) if st else [],
        }


def handle_delete(slot: str):
    with _lock:
        cleared = _slots.pop(slot, None) is not None
    return 200, {"boot_id": _BOOT_ID, "slot": slot, "cleared": cleared}


def stats_fragment() -> dict:
    """Caller holds _lock (availity_mock._stats keeps the snapshot atomic)."""
    return {
        "webhooks_received": _counts["webhook_received"],
        "webhooks_rejected": _counts["webhook_rejected"],
        "webhook_slots": len(_slots),
    }
