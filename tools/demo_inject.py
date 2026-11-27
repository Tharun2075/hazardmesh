#!/usr/bin/env python3
"""Demo inject for the live gateway: POST <gateway>/demo/inject {"scenario": "pothole"} with X-Demo-Token.

The public dashboard never calls /demo/inject and ships no token; this script is the only caller.
Env: GATEWAY_URL (e.g. https://app.condense.io/<deployment-uuid>/), DEMO_TOKEN (never printed).
The gateway must run with GATEWAY_DEMO_INJECT=1 and the same DEMO_TOKEN, else it answers 404.

    GATEWAY_URL=https://app.condense.io/<uuid>/ DEMO_TOKEN="$(secret-get ...)" python3 tools/demo_inject.py
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request


def main() -> int:
    base = os.environ.get("GATEWAY_URL", "").strip()
    token = os.environ.get("DEMO_TOKEN", "")
    if not base or not token:
        print("set GATEWAY_URL and DEMO_TOKEN", file=sys.stderr)
        return 2
    url = urllib.parse.urljoin(base if base.endswith("/") else base + "/", "demo/inject")   # keeps the path prefix
    req = urllib.request.Request(url, data=json.dumps({"scenario": "pothole"}).encode(), method="POST",
                                 headers={"content-type": "application/json", "x-demo-token": token})  # guard-scan: allow (header name)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            print(r.status, r.read().decode()[:500])
            return 0 if r.status == 202 else 1
    except urllib.error.HTTPError as e:
        print(e.code, e.read().decode()[:300], file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
