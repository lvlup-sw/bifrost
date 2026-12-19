"""Write the canonical-byte fixtures from an implementation that shares no code with the SDK.

The oracle reads each source with Python's json module, refuses repeated member names, sorts
members by their UTF-16 code units and writes strings with json.dumps. For the program profile
(integers only) this is RFC 8785. Run it from any directory:

    python3 contracts/sdk/test/fixtures/canonical/oracle.py

It rewrites cases.json beside this file. It also writes the members canonical and digest of
each entry of the shared format 4 fixtures, src/Bifrost.Platform.Contracts/fixtures/
service-definition-v4/cases.json, from the member document of the entry, and changes nothing
else in that file. The SDK tests and the .NET tests then check the same stated bytes and digests.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
SHARED = HERE.parents[4] / "src" / "Bifrost.Platform.Contracts" / "fixtures" / "service-definition-v4" / "cases.json"


class Refused(Exception):
    """A source that has no canonical program form."""

    def __init__(self, refusal: str) -> None:
        super().__init__(refusal)
        self.refusal = refusal


def unique_members(pairs):
    names = [name for name, _ in pairs]
    if len(names) != len(set(names)):
        raise Refused("duplicate-member")
    return dict(pairs)


def integer(token: str) -> int:
    if token == "-0":
        raise Refused("number-form")
    value = int(token)
    if abs(value) > 2**53 - 1:
        raise Refused("number-range")
    return value


def refuse_form(token: str):
    raise Refused("number-form")


def check_text(text: str) -> None:
    if "\x00" in text:
        raise Refused("nul")
    try:
        text.encode("utf-8")
    except UnicodeEncodeError as error:
        raise Refused("unpaired-surrogate") from error


def write(value) -> str:
    if value is None or isinstance(value, bool):
        return json.dumps(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        check_text(value)
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list):
        return "[" + ",".join(write(item) for item in value) + "]"
    names = sorted(value, key=lambda name: name.encode("utf-16-be"))
    for name in names:
        check_text(name)
    return "{" + ",".join(json.dumps(name, ensure_ascii=False) + ":" + write(value[name]) for name in names) + "}"


def canonical(source: bytes) -> str:
    try:
        text = source.decode("utf-8")
    except UnicodeDecodeError as error:
        raise Refused("encoding") from error
    try:
        value = json.loads(text, object_pairs_hook=unique_members, parse_int=integer,
                           parse_float=refuse_form, parse_constant=refuse_form)
    except RecursionError as error:
        raise Refused("depth") from error
    except json.JSONDecodeError as error:
        raise Refused("syntax") from error
    return write(value)


def entry(case: dict) -> dict:
    source = bytes.fromhex(case["sourceHex"]) if "sourceHex" in case else case["source"].encode("utf-8", "surrogatepass")
    try:
        text = canonical(source)
    except Refused as refused:
        if case.get("refusal") != refused.refusal:
            raise SystemExit(f"{case['id']}: the oracle refuses with {refused.refusal}, the case states {case.get('refusal')}")
        return case
    if "refusal" in case:
        raise SystemExit(f"{case['id']}: the oracle accepts a case that states {case['refusal']}")
    return {**case, "canonical": text, "digest": hashlib.sha256(text.encode("utf-8")).hexdigest()}


SOURCES = [
    {"id": "member-order", "source": '{"b":1,"a":2}'},
    {"id": "white-space-and-nesting", "source": ' { "z" : [ 1 , { "y" : true , "x" : null } ] ,\r\n\t"a" : "s" } '},
    {"id": "string-escapes", "source": '"\\u20ac$\\u000F\\u000aA\'\\u0042\\u0022\\u005c\\\\\\"\\/\\b\\f\\r\\t"'},
    {"id": "utf16-member-order", "source": '{"\\u20ac":"Euro Sign","\\r":"Carriage Return","\\ufb33":"Hebrew Letter Dalet With Dagesh",'
                                            '"1":"One","\\ud83d\\ude00":"Emoji: Grinning Face","\\u0080":"Control",'
                                            '"\\u00f6":"Latin Small Letter O With Diaeresis"}'},
    {"id": "raw-non-ascii", "source": '{"é":"ö€😀"," ":"line separator"}'},
    {"id": "integer-bounds", "source": '[9007199254740991,-9007199254740991,0,-1,10]'},
    {"id": "empty-containers", "source": '{"a":{},"b":[],"c":[[]],"d":""}'},
    {"id": "proto-member", "source": '{"__proto__":{"x":1},"constructor":2}'},
    {"id": "literal-words", "source": '[null,true,false]'},
    {"id": "duplicate-member", "source": '{"a":1,"a":2}', "refusal": "duplicate-member"},
    {"id": "duplicate-member-by-escape", "source": '{"a":1,"\\u0061":2}', "refusal": "duplicate-member"},
    {"id": "duplicate-member-nested", "source": '[{"k":{"x":1,"x":1}}]', "refusal": "duplicate-member"},
    {"id": "number-fraction", "source": '1.0', "refusal": "number-form"},
    {"id": "number-decimal", "source": '{"a":1.5}', "refusal": "number-form"},
    {"id": "number-exponent", "source": '1e2', "refusal": "number-form"},
    {"id": "number-minus-zero", "source": '-0', "refusal": "number-form"},
    {"id": "number-above-range", "source": '9007199254740992', "refusal": "number-range"},
    {"id": "number-below-range", "source": '-9007199254740992', "refusal": "number-range"},
    {"id": "string-nul", "source": '"a\\u0000b"', "refusal": "nul"},
    {"id": "member-nul", "source": '{"\\u0000":1}', "refusal": "nul"},
    {"id": "unpaired-high-surrogate", "source": '"\\ud800"', "refusal": "unpaired-surrogate"},
    {"id": "unpaired-low-surrogate", "source": '["\\udc00x"]', "refusal": "unpaired-surrogate"},
    {"id": "invalid-utf8", "sourceHex": "22ff22", "refusal": "encoding"},
    {"id": "byte-order-mark", "sourceHex": "efbbbf7b7d", "refusal": "syntax"},
    {"id": "trailing-comma", "source": '[1,]', "refusal": "syntax"},
    {"id": "trailing-text", "source": '{} {}', "refusal": "syntax"},
    {"id": "single-quotes", "source": "{'a':1}", "refusal": "syntax"},
    {"id": "raw-control-character", "source": '"a\tb"', "refusal": "syntax"},
    {"id": "leading-zero", "source": '01', "refusal": "syntax"},
    {"id": "empty-text", "source": '', "refusal": "syntax"},
]


def main() -> None:
    cases = [entry(case) for case in SOURCES]
    note = ("Canonical program bytes (DR-2). Each accepted case states its RFC 8785 text and the "
            "lowercase SHA-256 of its UTF-8 bytes. Each refused case states its refusal. "
            "Written by oracle.py, which shares no code with the SDK.")
    (HERE / "cases.json").write_text(json.dumps({"note": note, "cases": cases}, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    shared = json.loads(SHARED.read_text(encoding="utf-8"))
    for item in shared:
        text = canonical(json.dumps(item["document"], ensure_ascii=False).encode("utf-8"))
        item["canonical"] = text
        item["digest"] = hashlib.sha256(text.encode("utf-8")).hexdigest()
    SHARED.write_text(json.dumps(shared, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
