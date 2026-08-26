"""Role 1a — Availity over REST (billing.eligibility.engines.availity-api).

Three calls per eligibility request: POST /token, POST /coverages, GET
/coverages/{id}. The GET body is what drives the whole X12-free mapping path, so
it has to be a faithful coverage response, not a stub.

Handlers return (status, body) and do no I/O; availity_mock owns the socket.
"""

import json
import os
import random
from collections import Counter

from mock_config import (_CLIENT_ID, _CLIENT_SECRET, _ERROR_PCT, _PENDING_PCT,
                         _TEMPLATE_PATH, _TRACK_MEMBERS, _lock, _counts, bump,
                         _roll, _sleep_latency)

# --------------------------------------------------------------------------- #
# Coverage body template.
#
# A trimmed-but-representative Availity coverage response that drives every major
# branch of the mapping layer (billing.eligibility.engines.availity-api.mapping):
# patient/subscriber/payer/provider, a plan with class + dates, and benefits that
# cover statusDetails, amounts (USD + Percent + deductible total), limitations,
# nonCovered (excluded), and contact-only items. Faithful to the real
# fixtures/availity-response-sample.json so the mapper does real CPU work and never
# errors. Point AVAILITY_MOCK_TEMPLATE at that fixture for the full 16-benefit body.
# --------------------------------------------------------------------------- #
_BUILTIN_TEMPLATE = {
    "id": "MOCK-COVERAGE",
    "status": "Complete",
    "statusCode": "4",
    "controlNumber": "11112222333",
    "customerId": "111222",
    "asOfDate": "2025-12-19T05:00:00.000+0000",
    "updatedDate": "2025-12-19T11:30:03.000+0000",
    "createdDate": "2025-12-19T11:30:03.000+0000",
    "patient": {
        "firstName": "SPONGEBOB",
        "middleName": "S",
        "lastName": "SQUAREPANTS",
        "birthDate": "1999-05-01T05:00:00.000+0000",
        "genderCode": "M",
        "gender": "Male",
        "subscriberRelationship": "Self",
        "subscriberRelationshipCode": "18",
        "updateYourRecords": False,
        "address": {
            "line1": "124 CONCH STREET",
            "line2": "APT 2B",
            "city": "BIKINI BOTTOM",
            "state": "Pacific",
            "stateCode": "PO",
            "zipCode": "111122223",
        },
    },
    "subscriber": {
        "firstName": "SPONGEBOB",
        "lastName": "SQUAREPANTS",
        "memberId": "111222333",
        "priorIdentificationNumber": "PRIOR123456",
        "genderCode": "M",
        "birthDate": "1999-05-01T05:00:00.000+0000",
    },
    "payer": {
        "name": "OCEAN MEDICAID",
        "payerId": "11111",
        "responseName": "Pacific Ocean Healthcare Services",
        "responsePayerId": "111122223333P",
    },
    "requestingProvider": {"lastName": "KRUSTY KRAB CLINIC", "npi": "1111222233"},
    "supplementalInformation": {"eligibleForCOB": True},
    "plans": [
        {
            "groupNumber": "015",
            "planNumber": "MLTSSW",
            "planName": "MLTSSW MANAGED CARE",
            "insuranceType": "Health Maintenance Organization (HMO) - Medicare Risk",
            "insuranceTypeCode": "HN",
            "status": "Active Coverage",
            "statusCode": "1",
            "coverageStartDate": "2025-01-01T05:00:00.000+0000",
            "coverageEndDate": "2099-12-31T05:00:00.000+0000",
            "eligibilityStartDate": "2023-07-01T00:00:00.000+0000",
            "benefits": [
                {
                    "name": "Health Benefit Plan Coverage",
                    "type": "30",
                    "status": "Active Coverage",
                    "statusCode": "1",
                    "statusDetails": {
                        "noNetwork": [
                            {
                                "description": "TEST MEDICAID PROGRAM ABC",
                                "insuranceType": "Medicaid",
                                "insuranceTypeCode": "MC",
                                "status": "Active Coverage",
                                "statusCode": "1",
                                "level": "Individual",
                                "levelCode": "IND",
                                "addedDate": "2025-07-02T04:00:00.000+0000",
                                "eligibilityStartDate": "2025-08-01T04:00:00.000+0000",
                                "eligibilityEndDate": "2025-12-31T05:00:00.000+0000",
                                "benefitBeginDate": "2018-01-01T05:00:00.000+0000",
                                "benefitEndDate": "2099-12-31T05:00:00.000+0000",
                                "payerNotes": ["24 QUALIFIED MEDICARE BENEFICIARY (QMB)"],
                            }
                        ]
                    },
                    "amounts": {
                        "coPayment": {
                            "noNetwork": [
                                {
                                    "amount": "0",
                                    "units": "USD",
                                    "description": "MLTSSW",
                                    "periodStartDate": "2025-08-01T04:00:00.000+0000",
                                    "periodEndDate": "2025-12-31T05:00:00.000+0000",
                                    "payerNotes": ["LTSS - HOME HEALTH - PA REQ"],
                                }
                            ]
                        },
                        "coInsurance": {
                            "noNetwork": [{"amount": "0", "units": "Percent"}]
                        },
                        "deductibles": {
                            "noNetwork": [
                                {
                                    "amount": "0",
                                    "total": "0",
                                    "remaining": "0",
                                    "units": "USD",
                                    "insuranceTypeCode": "MB",
                                    "insuranceType": "Medicare Part B",
                                    "levelCode": "IND",
                                    "level": "Individual",
                                }
                            ]
                        },
                    },
                },
                {
                    "name": "Dental Care",
                    "type": "35",
                    "nonCovered": {
                        "noNetwork": [
                            {
                                "insuranceType": "Medicaid",
                                "insuranceTypeCode": "MC",
                                "level": "Individual",
                                "levelCode": "IND",
                                "description": "TEST MEDICAID PROGRAM ABC",
                                "contacts": [
                                    {
                                        "type": "Payer",
                                        "typeCode": "PR",
                                        "name": "TEST PAYER INC",
                                        "memberId": "MBR-999888",
                                        "network": "out",
                                    }
                                ],
                            }
                        ]
                    },
                    "limitations": {
                        "noNetwork": [
                            {"level": "Individual", "levelCode": "IND",
                             "lastVisitDate": "2001-01-17T05:00:00.000+0000"}
                        ]
                    },
                },
                {
                    "name": "Pharmacy Vendor",
                    "type": "89",
                    "contacts": [
                        {
                            "type": "Vendor",
                            "typeCode": "VN",
                            "name": "TEST PHARMACY RX",
                            "contactInformation": [{"url": "WWW.TESTPHARMACY.COM"}],
                        }
                    ],
                },
            ],
        }
    ],
}


def _load_template() -> dict:
    if _TEMPLATE_PATH:
        with open(_TEMPLATE_PATH, "r") as fh:
            return json.load(fh)
    return _BUILTIN_TEMPLATE


_TEMPLATE = _load_template()


_member_submits = Counter()   # memberId -> POST /coverages count (only if _TRACK_MEMBERS)

def _coverage_body(member_id: str | None) -> dict:
    """Return the template body, stamping the per-request id/memberId so responses
    look distinct and the contained Coverage carries the submitted member id."""
    body = json.loads(json.dumps(_TEMPLATE))  # cheap deep copy; isolates per-request edits
    cov_id = f"MOCK-{member_id or random.randrange(10**12)}-{random.randrange(10**6)}"
    body["id"] = cov_id
    if member_id:
        body.setdefault("subscriber", {})["memberId"] = member_id
    return body



def handle_token(form: dict):
    bump("token")
    _sleep_latency()
    if (_CLIENT_ID and form.get("client_id") != _CLIENT_ID) or (
        _CLIENT_SECRET and form.get("client_secret") != _CLIENT_SECRET
    ):
        bump("unauthorized")
        return 401, {"error": "invalid_client"}
    return 200, {"access_token": "mock-token", "token_type": "Bearer",
                 "expires_in": 3600, "scope": form.get("scope", "hipaa")}


def handle_post_coverages(form: dict):
    bump("coverages_post")
    member_id = form.get("memberId")
    if _TRACK_MEMBERS and member_id:
        with _lock:
            _member_submits[member_id] += 1
    _sleep_latency()
    if _roll(_ERROR_PCT):
        bump("error")
        return 400, {"errors": [
            {"field": "memberId",
             "errorMessage": "Invalid/Missing Subscriber/Insured ID"}]}
    # Availity returns the created coverage; engine only reads :id from this body.
    return 200, {"id": f"MOCK-{member_id or random.randrange(10**12)}"
                       f"-{random.randrange(10**6)}",
                 "status": "Complete"}


def handle_get_coverage(coverage_id: str):
    bump("coverage_get")
    _sleep_latency()
    if _roll(_PENDING_PCT):
        bump("pending")
        # engine pending set: {"In Progress", "Communication Error, Retrying"}
        return 200, {"id": coverage_id, "status": "In Progress"}
    # member id is embedded in the coverage id by handle_post_coverages
    # (MOCK-<member>-<n>)
    member_id = coverage_id.split("-")[1] if coverage_id.startswith("MOCK-") else None
    body = _coverage_body(member_id)
    body["id"] = coverage_id
    return 200, body


def stats_fragment() -> dict:
    """Caller holds _lock (availity_mock._stats keeps the snapshot atomic)."""
    stats = {
        "token_requests": _counts["token"],
        "coverages_posts": _counts["coverages_post"],
        "coverage_gets": _counts["coverage_get"],
        "pending_returned": _counts["pending"],
        "errors_returned": _counts["error"],
    }
    if _TRACK_MEMBERS:
        stats["distinct_members"] = len(_member_submits)
        stats["duplicate_member_submits"] = {
            m: c for m, c in _member_submits.items() if c > 1}
    return stats
