"""Shared knobs and process identity.

Everything here is read by both roles (see availity_mock.py for what those are),
or is a helper that does nothing but read a tunable. Role-specific state lives
with its role: coverage tracking in availity_rest, code-42 bookkeeping in
availity_soap, delivery slots in ent_webhook_receiver.
"""

import os
import random
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timezone

# Tunables. Effects and defaults are tabulated in README.md — here, only what a
# variable's name does not already say. Grouped by which role it steers.

# Both roles.
_HOST = os.getenv("AVAILITY_MOCK_HOST", "0.0.0.0")
_PORT = int(os.getenv("AVAILITY_MOCK_PORT", "8090"))

# Role 1 — Availity.
_LATENCY_MS = float(os.getenv("AVAILITY_MOCK_LATENCY_MS", "0"))
_LATENCY_JITTER_MS = float(os.getenv("AVAILITY_MOCK_LATENCY_JITTER_MS", "0"))
# REST-only: SOAP is synchronous real-time, the engine never polls it.
_PENDING_PCT = float(os.getenv("AVAILITY_MOCK_PENDING_PCT", "0"))
_ERROR_PCT = float(os.getenv("AVAILITY_MOCK_ERROR_PCT", "0"))
# AAA03 reason on an errored SOAP set. 42 ("Unable to Respond at Current Time") is
# the transient condition the engine auto-retries (BIL-2067) instead of failing;
# RECOVER_AFTER>0 then lets a member succeed after N rejects, so a retry actually
# recovers rather than only exhausting. SOAP/X12 only — REST errors carry no code.
_REJECT_CODE = os.getenv("AVAILITY_MOCK_REJECT_CODE", "79").strip()
_RECOVER_AFTER = int(os.getenv("AVAILITY_MOCK_RECOVER_AFTER", "0"))
_TEMPLATE_PATH = os.getenv("AVAILITY_MOCK_TEMPLATE", "").strip()
_CLIENT_ID = os.getenv("AVAILITY_MOCK_CLIENT_ID", "").strip()
_CLIENT_SECRET = os.getenv("AVAILITY_MOCK_CLIENT_SECRET", "").strip()
_TRACK_MEMBERS = os.getenv("AVAILITY_MOCK_TRACK_MEMBERS", "0") == "1"
# SOAP engine: optional WSSE check. If set, the CORE envelope's UsernameToken must
# match or the mock returns a SOAP fault (-> engine fails the whole batch).
_SOAP_USERNAME = os.getenv("AVAILITY_MOCK_SOAP_USERNAME", "").strip()
_SOAP_PASSWORD = os.getenv("AVAILITY_MOCK_SOAP_PASSWORD", "").strip()
# Role 2 — Eligibility ENT (webhook receiver). STORE_BODY defaults to "summary" because the
# pre-BIL-2117 individual event carries a whole CoverageEligibilityResponse: "full"
# means PHI in memory and in test logs. The caps keep a long-lived shared deployment
# bounded.
_WEBHOOK_STORE_BODY = os.getenv("AVAILITY_MOCK_WEBHOOK_STORE_BODY", "summary").strip()
_WEBHOOK_MAX_SLOTS = int(os.getenv("AVAILITY_MOCK_WEBHOOK_MAX_SLOTS", "200"))
_WEBHOOK_MAX_PER_SLOT = int(os.getenv("AVAILITY_MOCK_WEBHOOK_MAX_PER_SLOT", "50"))
_WEBHOOK_SLOT_TTL_S = int(os.getenv("AVAILITY_MOCK_WEBHOOK_SLOT_TTL_S", "3600"))

# Identifies this process. The mock runs as a single replica with in-memory
# state, and it is redeployed often — a restart is indistinguishable from "the
# webhook never arrived" unless the reader can tell the process changed. A test
# reads boot_id before it starts and again when it reads results: same id + no
# delivery is a real failure, changed id + no delivery means the attempt was
# lost with the state.
#
# A lost attempt does NOT have to end the test. billing keeps the delivery row
# and its id is deterministic (`webhook-batch-<batch-id>` /
# `webhook-request-<request-id>`), so the caller re-triggers with the
# `billing.eligibility/webhook-redeliver` RPC and gets a fresh POST in seconds —
# billing's own retry would otherwise be 5 minutes out. Nothing is persisted
# here on purpose: the redelivery path is cheaper than a volume, and it exercises
# the delivery code again instead of trusting a stale record.
_BOOT_ID = uuid.uuid4().hex
_STARTED_AT = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


# --------------------------------------------------------------------------- #
# Counters (aggregate, always on) + optional per-member tracking.
# --------------------------------------------------------------------------- #
_lock = threading.Lock()
# Aggregate counters for /stats. Shared because /stats reports both roles in one
# body; each role owns its own keys and its own extra bookkeeping.
_counts = Counter()


def bump(key: str) -> None:
    with _lock:
        _counts[key] += 1


def _sleep_latency() -> None:
    """Mimic Availity round-trip so per-request cost resembles production."""
    if _LATENCY_MS <= 0 and _LATENCY_JITTER_MS <= 0:
        return
    delay = _LATENCY_MS
    if _LATENCY_JITTER_MS > 0:
        delay += random.uniform(-_LATENCY_JITTER_MS, _LATENCY_JITTER_MS)
    if delay > 0:
        time.sleep(delay / 1000.0)


def _roll(pct: float) -> bool:
    return pct > 0 and random.uniform(0, 100) < pct


