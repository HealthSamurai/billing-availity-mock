"""Role 2a — the consumer's request model, mirrored.

This is the one file that has to track platform-eligibility-service. It mirrors
`EligibilityBatchCompletedEvent` in
`eligibility_service/schemas/eligibility_aidbox.py`, the body type of
POST /eligibility_service/v1/eligibility-bundle-event:

    event:     str
    timestamp: datetime
    data:      {batch-id: str, tenant-id: str}      # both required

`EligibilityBatchData` aliases both ids and does not set `populate_by_name`, so
those hyphenated spellings are the only ones accepted; extras are ignored, as
pydantic does by default.

Hand-rolled so the mock stays stdlib-only. What is mirrored is the model's
VERDICT, not the service's wire format: the real service rewraps validation
errors as `{"errors": [...]}` through its own RequestValidationError handler,
while what comes back from here is the raw pydantic shape. billing reads only the
status code (`http.clj` classify-status), so the verdict is what must match.

When the consumer's schema changes, this is the file to diff.
"""

from datetime import datetime

CONTRACTS = ("hhax-batch",)

def _err(loc: list, typ: str, msg: str) -> dict:
    """A FastAPI/pydantic-shaped validation error, minus `input` (it would echo
    the rejected body back into the response and the record)."""
    return {"type": typ, "loc": ["body"] + loc, "msg": msg}


def _is_datetime(v) -> bool:
    if isinstance(v, bool):
        return False
    if isinstance(v, (int, float)):
        return True
    if not isinstance(v, str):
        return False
    try:
        datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def _validate_hhax_batch(body) -> list:
    """Mirror of EligibilityBatchCompletedEvent in the consumer
    (platform-eligibility-service `eligibility_service/schemas/eligibility_aidbox.py`),
    the body type of POST /eligibility_service/v1/eligibility-bundle-event:

        event:     str
        timestamp: datetime
        data:      {batch-id: str, tenant-id: str}      # both required

    All three fields are required, so a missing `data` alone is a 422. Returns
    the list of errors; empty means the consumer would have accepted the body.

    Kept as a hand-rolled check on purpose: this file is stdlib-only so it runs
    anywhere without a build. The e2e test asserts against the real model."""
    if not isinstance(body, dict):
        return [_err([], "model_attributes_type",
                     "Input should be a valid dictionary or object to extract fields from")]
    errors = []

    if "event" not in body:
        errors.append(_err(["event"], "missing", "Field required"))
    elif not isinstance(body["event"], str):
        errors.append(_err(["event"], "string_type", "Input should be a valid string"))

    if "timestamp" not in body:
        errors.append(_err(["timestamp"], "missing", "Field required"))
    elif not _is_datetime(body["timestamp"]):
        errors.append(_err(["timestamp"], "datetime_parsing", "Input should be a valid datetime"))

    if "data" not in body:
        errors.append(_err(["data"], "missing", "Field required"))
    elif not isinstance(body["data"], dict):
        errors.append(_err(["data"], "model_attributes_type",
                           "Input should be a valid dictionary or object to extract fields from"))
    else:
        for alias in ("batch-id", "tenant-id"):
            if alias not in body["data"]:
                errors.append(_err(["data", alias], "missing", "Field required"))
            elif not isinstance(body["data"][alias], str):
                errors.append(_err(["data", alias], "string_type",
                                   "Input should be a valid string"))
    return errors



def validate(contract: str, body, parse_ok: bool) -> list:
    """Errors the consumer would have raised; empty means it would have accepted.

    An unknown contract fails loudly rather than degrading to "accept anything" —
    a typo'd ?contract= must not hand back a false green.
    """
    if contract not in CONTRACTS:
        return [_err([], "unknown_contract", f"Unknown contract {contract!r}")]
    if not parse_ok:
        return [_err([], "json_invalid", "JSON decode error")]
    return _validate_hhax_batch(body)
