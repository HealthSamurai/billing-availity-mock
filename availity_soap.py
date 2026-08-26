"""Role 1b — Availity over SOAP (billing.eligibility.engines.availity-soap).

One CAQH CORE envelope in, one out: an X12 270 with 1..N transaction sets becomes
a matching 271. This is the channel production actually routes RealTime-capable
payers to (ADR-0008), and the 271 body drives the heavy X12 -> FHIR mapping.

Handlers return (status, xml); availity_mock owns the socket.
"""

import random
import re
from collections import Counter

from mock_config import (_ERROR_PCT, _RECOVER_AFTER, _REJECT_CODE, _SOAP_PASSWORD,
                         _SOAP_USERNAME, _counts, _lock, bump, _roll,
                         _sleep_latency)

_retry_rejects = Counter()    # memberId -> code-42 rejections so far (only if _RECOVER_AFTER)

def _should_reject_set(sub: dict) -> bool:
    """Decide whether an inbound 270 set gets a reject 271.

    RECOVER_AFTER mode: reject a member's first N submits (keyed by memberId),
    then let it succeed — so a code-42 retry actually recovers. Falls back to
    the random ERROR_PCT roll when RECOVER_AFTER is disabled or the member has
    no id to key on."""
    if _RECOVER_AFTER > 0:
        member = sub.get("member")
        if member:
            with _lock:
                seen = _retry_rejects[member]
                if seen < _RECOVER_AFTER:
                    _retry_rejects[member] = seen + 1
                    return True
            return False
    return _roll(_ERROR_PCT)



# --------------------------------------------------------------------------- #
# SOAP / X12 270 -> 271  (availity-soap engine).
#
# The SOAP engine posts ONE CAQH CORE envelope carrying an X12 270 (1..N
# transaction sets — deferred batches share an interchange). We parse it, echo
# each set's BHT03, and emit a matching X12 271 wrapped in a CORE response
# envelope. The 271 body below is the proven-good fixture from the billing repo
# (engines/availity_soap/x12_271_test.clj `x12-271-sample`) — it parses through
# parse-271 + assembly into a complete CoverageEligibilityResponse, so the mapper
# does real CPU work. We only substitute element VALUES in place (BHT03, TRN,
# NM1*IL, DMG, ST/SE control) — never add/remove segments — so SE01 stays valid.
# --------------------------------------------------------------------------- #

_PAYLOAD_RE = re.compile(r"<(?:\w+:)?Payload\b[^>]*>(.*?)</(?:\w+:)?Payload>", re.S)
_CDATA_RE = re.compile(r"<!\[CDATA\[(.*?)\]\]>", re.S)
_WSSE_USER_RE = re.compile(r"<(?:\w+:)?Username>(.*?)</(?:\w+:)?Username>", re.S)
_WSSE_PASS_RE = re.compile(r"<(?:\w+:)?Password\b[^>]*>(.*?)</(?:\w+:)?Password>", re.S)


def _first(rx: re.Pattern, s: str) -> str | None:
    m = rx.search(s or "")
    return m.group(1).strip() if m else None

# 271 envelope reused verbatim from the test fixture so it is guaranteed parseable
# (fixed-width ISA, repetition separator '|'). Control numbers are constant — they
# do not affect request<->response matching (that is BHT03 only) and need not be
# unique for parse-271.
_271_ISA = ("ISA*00*          *00*          *ZZ*6175910AAC21T  *ZZ*54503516A      "
            "*061130*1445*|*00501*309242122*0*P*:")
_271_GS = "GS*HB*617591011C21T*545035165*20030924*21000083*309001*X*005010X279A1"
_271_IEA_CTRL = "309242122"
_271_GS_CTRL = "309001"


def _extract_270(soap_body: str) -> str | None:
    """Pull the X12 270 string out of the CORE envelope's <Payload> (CDATA or
    escaped). Returns None if no ISA-bearing payload is present."""
    for payload in _PAYLOAD_RE.findall(soap_body):
        m = _CDATA_RE.search(payload)
        text = (m.group(1) if m else payload).strip()
        if "ISA" in text:
            return text
    return None


def _x12_delims(x12: str) -> tuple[str, str]:
    """Detect (element_sep, segment_terminator) from the 270's ISA. element_sep is
    the 4th char of ISA; the segment terminator is whatever ends ISA right before
    the GS segment. Falls back to the common '*' / '~'."""
    i = x12.find("ISA")
    elem = x12[i + 3] if i != -1 and len(x12) > i + 3 else "*"
    gs = x12.find("GS" + elem)
    seg = x12[gs - 1] if gs > 0 else "~"
    return elem, seg


def _split_270_sets(x12: str) -> list[list[list[str]]]:
    """Split a 270 interchange into transaction sets (ST..SE), each a list of
    segments, each segment a list of elements."""
    elem, seg = _x12_delims(x12)
    segments = [s.strip() for s in x12.split(seg) if s.strip()]
    sets, current = [], None
    for raw in segments:
        els = raw.split(elem)
        tag = els[0]
        if tag == "ST":
            current = [els]
        elif current is not None:
            current.append(els)
            if tag == "SE":
                sets.append(current)
                current = None
    return sets


def _subscriber_from_set(segments: list[list[str]]) -> dict:
    """Extract BHT03 (required for matching) and subscriber NM1*IL / DMG (for
    distinct-looking responses) from one 270 transaction set."""
    out = {"bht03": None, "last": None, "first": None, "member": None, "dob": None}
    for els in segments:
        tag = els[0]
        if tag == "BHT" and len(els) > 3:
            out["bht03"] = els[3]
        elif tag == "NM1" and len(els) > 1 and els[1] == "IL":
            out["last"] = els[3] if len(els) > 3 and els[3] else None
            out["first"] = els[4] if len(els) > 4 and els[4] else None
            out["member"] = els[9] if len(els) > 9 and els[9] else None
        elif tag == "DMG" and len(els) > 2:
            out["dob"] = els[2] or None
    return out


def _build_271_set(sub: dict) -> list[str]:
    """Build one 271 ST/SE transaction set (segment strings) echoing the inbound
    set's BHT03 and subscriber. SE01 is computed from the real segment count."""
    bht = sub["bht03"] or "".join(random.choice("0123456789") for _ in range(8))
    last = sub["last"] or "LASTNAME"
    first = sub["first"] or "FIRSTNAME"
    member = sub["member"] or "11111"
    dob = sub["dob"] or "19991231"
    body = [
        f"BHT*0022*11*{bht}*20030924*21000083",
        "HL*1**20*1",
        "NM1*PR*2*Texas Medicaid/Healthcare Services*****PI*617591011C21P",
        "HL*2*1*21*1",
        "NM1*1P*2*ORGANIZATION NAME*****SV*1111111111",
        "HL*3*2*22*0",
        f"TRN*2*{bht}*9999999999",
        "TRN*1*XXXXXXXXEL.199912310000000*1111111111",
        f"NM1*IL*1*{last}*{first}*M***MI*{member}",
        "REF*SY*111111111",
        "REF*F6*HICN123456",
        "REF*1W*MR789012",
        "N3*100 MAIN STREET",
        "N4*TOWN*TX*12345",
        f"DMG*D8*{dob}",
        "DTP*346*D8*20141201",
        "EB*1*IND*30|98|48|47|33|MH|1|UC|AL|86|50*MC*100 TRADITIONAL MEDICAID",
        "REF*9F*GRP001",
        "DTP*318*D8*20140918",
        "DTP*356*D8*20140901",
        "DTP*357*D8*20150430",
        "EB*A**30|98|48|47|33|MH|1|UC|AL|86|50**100 TRADITIONAL MEDICAID***0",
        "DTP*193*D8*20140901",
        "DTP*194*D8*20150430",
        "EB*B**30|98|48|47|33|MH|1|UC|AL|86|50**100 TRADITIONAL MEDICAID**0",
        "DTP*193*D8*20140901",
        "DTP*194*D8*20150430",
        "EB*C**30**100 TRADITIONAL MEDICAID*23*0",
        "DTP*193*D8*20140901",
        "DTP*194*D8*20150430",
        "EB*C**30**100 TRADITIONAL MEDICAID*29*0",
        "DTP*356*D8*20090101",
        "DTP*357*D8*20090202",
        "EB*I*IND*35|88*MC*100 TRADITIONAL MEDICAID",
        "DTP*193*D8*20140901",
        "DTP*194*D8*20150430",
        "EB*1*IND*30|98|48|47|33|MH|1|UC|AL|86|50*OT*A1HEALTHPLAN NAME",
        "DTP*318*D8*20141007",
        "DTP*356*D8*20141001",
        "DTP*357*D8*20150430",
        "LS*2120",
        "NM1*1P*2*HEALTH PLAN INC*****PI*9876543210",
        "PER*IC**TE*2125551234*FX*2125555678",
        "N3*500 PARK AVE",
        "N4*NEW YORK*NY*10001",
        "LE*2120",
    ]
    segs = [f"ST*271*{bht}*005010X279A1"] + body
    segs.append(f"SE*{len(segs) + 1}*{bht}")
    return segs


def _build_271_rejection_set(sub: dict) -> list[str]:
    """Build a 271 set carrying a subscriber-level AAA*N* rejection (engine ->
    x12-response-rejected -> per-request validation error). BHT03 still echoed.
    AAA03 reject reason code is _REJECT_CODE (default 79; set 42 for the code-42
    transient-retry path)."""
    bht = sub["bht03"] or "".join(random.choice("0123456789") for _ in range(8))
    last = sub["last"] or "DOE"
    first = sub["first"] or "JANE"
    member = sub["member"] or "W1"
    dob = sub["dob"] or "19900101"
    segs = [
        f"ST*271*{bht}*005010X279A1",
        f"BHT*0022*11*{bht}*20260325*1113",
        "HL*1**20*1",
        "NM1*PR*2*TEXAS MEDICAID*****46*10186",
        "HL*2*1*21*1",
        "NM1*1P*2*PROVIDER*****XX*1234567890",
        "HL*3*2*22*0",
        f"NM1*IL*1*{last}*{first}****MI*{member}",
        f"DMG*D8*{dob}*F",
        f"AAA*N**{_REJECT_CODE}*C",
    ]
    segs.append(f"SE*{len(segs) + 1}*{bht}")
    return segs


def _build_271_interchange(set_segment_lists: list[list[str]]) -> str:
    """Wrap N transaction sets in the fixture ISA/GS .. GE/IEA envelope."""
    lines = [_271_ISA, _271_GS]
    for segs in set_segment_lists:
        lines.extend(segs)
    lines.append(f"GE*{len(set_segment_lists)}*{_271_GS_CTRL}")
    lines.append(f"IEA*1*{_271_IEA_CTRL}")
    return "~".join(lines) + "~"


def _soap_271_envelope(x12_271: str) -> str:
    payload_id = str(random.randrange(10 ** 18))
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
        "<soapenv:Body>"
        '<ns1:COREEnvelopeRealTimeResponse '
        'xmlns:ns1="http://www.caqh.org/SOAP/WSDL/CORERule2.0.1.xsd">'
        "<PayloadType>X12_271_Response_005010X279A1</PayloadType>"
        "<ProcessingMode>RealTime</ProcessingMode>"
        f"<PayloadID>{payload_id}</PayloadID>"
        f"<Payload><![CDATA[{x12_271}]]></Payload>"
        "</ns1:COREEnvelopeRealTimeResponse>"
        "</soapenv:Body></soapenv:Envelope>"
    )


def _soap_fault_envelope(reason: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
        "<soapenv:Body><soapenv:Fault>"
        "<faultcode>soapenv:Server</faultcode>"
        f"<faultstring>{reason}</faultstring>"
        "</soapenv:Fault></soapenv:Body></soapenv:Envelope>"
    )


def _build_271_for_270(x12_270: str) -> tuple[str, int, int]:
    """Turn an inbound 270 into a 271 interchange string. Returns
    (x12_271, set_count, rejected_count)."""
    sets = _split_270_sets(x12_270)
    rejected = 0
    out_sets = []
    for s in sets:
        sub = _subscriber_from_set(s)
        if _should_reject_set(sub):
            out_sets.append(_build_271_rejection_set(sub))
            rejected += 1
        else:
            out_sets.append(_build_271_set(sub))
    return _build_271_interchange(out_sets), len(out_sets), rejected


def handle(body: str):
    """Parse the 270 out of the CORE envelope and emit a matching 271 (one set
    per inbound set, BHT03 echoed). One round trip — no poll."""
    bump("soap_request")
    if (_SOAP_USERNAME and _first(_WSSE_USER_RE, body) != _SOAP_USERNAME) or (
        _SOAP_PASSWORD and _first(_WSSE_PASS_RE, body) != _SOAP_PASSWORD
    ):
        bump("unauthorized")
        return 500, _soap_fault_envelope("WSSE authentication failed")
    x12_270 = _extract_270(body)
    if not x12_270:
        bump("soap_fault")
        return 500, _soap_fault_envelope("No X12 270 payload found")
    _sleep_latency()
    x12_271, set_count, rejected = _build_271_for_270(x12_270)
    with _lock:
        _counts["soap_sets"] += set_count
        _counts["soap_rejected"] += rejected
    return 200, _soap_271_envelope(x12_271)


def stats_fragment() -> dict:
    """Caller holds _lock (availity_mock._stats keeps the snapshot atomic)."""
    stats = {
        "soap_requests": _counts["soap_request"],
        "soap_transaction_sets": _counts["soap_sets"],
        "soap_rejected": _counts["soap_rejected"],
        "soap_faults": _counts["soap_fault"],
    }
    if _RECOVER_AFTER > 0:
        stats["reject_code"] = _REJECT_CODE
        stats["recover_after"] = _RECOVER_AFTER
        stats["members_in_retry"] = sum(
            1 for c in _retry_rejects.values() if c < _RECOVER_AFTER)
        stats["members_recovered"] = sum(
            1 for c in _retry_rejects.values() if c >= _RECOVER_AFTER)
    return stats
