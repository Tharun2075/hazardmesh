#!/usr/bin/env python3
"""Validate JSON messages against schemas/*.json (draft 2020-12).

usage: validate_schemas.py [--schema NAME] FILE...
The schema is taken from --schema, else from the file name prefix (raw-*, hazard-*, advisory-*,
dlq-*, truth-*, vehicle-alert-*). Files under samples/bad/ are EXPECTED to fail; everything else must pass.
A file may hold one JSON object or JSON Lines. Exit 0 when every expectation holds.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys

from jsonschema import Draft202012Validator

ROOT = pathlib.Path(__file__).resolve().parent.parent
SCHEMA_DIR = ROOT / "schemas"
NAMES = ("raw", "hazard", "advisory", "dlq", "truth", "vehicle-alert")


def load_validators() -> dict[str, Draft202012Validator]:
    out = {}
    for n in NAMES:
        schema = json.loads((SCHEMA_DIR / f"{n}.json").read_text())
        Draft202012Validator.check_schema(schema)
        out[n] = Draft202012Validator(schema)
    return out


def errors_for(validator: Draft202012Validator, msg) -> list[str]:
    return [f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}" for e in validator.iter_errors(msg)]


def schema_name(path: pathlib.Path, forced: str | None) -> str:
    if forced:
        return forced
    for n in NAMES:
        if path.name.startswith(n + "-") or path.name.startswith(n + "."):
            return n
    raise SystemExit(f"cannot tell schema for {path}; use --schema")


def messages(path: pathlib.Path):
    text = path.read_text()
    try:
        yield json.loads(text)
    except json.JSONDecodeError:
        for line in text.splitlines():
            if line.strip():
                yield json.loads(line)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--schema", choices=NAMES)
    ap.add_argument("files", nargs="+")
    a = ap.parse_args()
    vals = load_validators()
    failed = 0
    for f in a.files:
        p = pathlib.Path(f)
        expect_bad = "bad" in p.parts
        name = schema_name(p, a.schema)
        for i, msg in enumerate(messages(p)):
            errs = errors_for(vals[name], msg)
            ok = (bool(errs) == expect_bad)
            tag = "PASS" if ok else "FAIL"
            what = ("rejected: " + errs[0]) if errs else "valid"
            print(f"{tag} {p} #{i} [{name}] {'expect-bad' if expect_bad else 'expect-good'} -> {what}")
            failed += 0 if ok else 1
    print(f"{'OK' if not failed else 'FAILED'}: {failed} unexpected result(s)")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
