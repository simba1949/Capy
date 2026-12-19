"""Zero-dependency Python Plugin SDK for Capy JSON-RPC 2.0 stdio plugins.

Schema source of truth: ../openrpc.json
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any, Callable


def credential_placeholder(cred_id: str) -> str:
    """Return the kernel-injected credential placeholder (never expose raw secrets)."""
    return f"{{{{capy:cred:{cred_id}}}}}"


def run_stdio_plugin(handler: Callable[[str, dict[str, Any]], Any]) -> None:
    """Serve newline-delimited JSON-RPC 2.0 plugin calls over stdin/stdout."""
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError as exc:
            _emit({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(exc)}})
            continue

        req_id = req.get("id")
        method = req.get("method", "")
        params = req.get("params") or {}

        if method == "sys/ping":
            _emit({"jsonrpc": "2.0", "id": req_id, "result": {"status": "ok", "pid": os.getpid()}})
            continue

        try:
            result = handler(method, params)
            _emit({"jsonrpc": "2.0", "id": req_id, "result": result})
        except Exception as exc:  # noqa: BLE001
            _emit({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": str(exc)}})


def _emit(payload: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()
