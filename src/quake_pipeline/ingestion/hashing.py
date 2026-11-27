"""Canonical JSON and the payload hash that keys the bronze table."""

import hashlib
import json
from typing import Any


def canonical_json(obj: Any) -> str:
    """Return JSON with sorted keys and no spaces, so equal objects hash equally."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def payload_hash(feature: Any) -> str:
    """Return the SHA-256 hex digest of the canonical JSON of one feature."""
    return hashlib.sha256(canonical_json(feature).encode("utf-8")).hexdigest()
