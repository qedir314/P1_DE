"""Detect changes in the USGS response shape, one fetched page at a time.

The description of what we expect lives in `expected_schema.py`. A harmless change
(a new field, a new API version, a change on an optional field) is reported and the
run continues; a required field that disappears from every record or arrives with a
new type raises `SchemaDriftError`. Findings are stored in
`ops.schema_drift_events`, at most once per run, kind and field.
"""

import logging
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import psycopg

from quake_pipeline.errors import SchemaDriftError
from quake_pipeline.ingestion.expected_schema import (
    EXPECTED_API_VERSION,
    EXPECTED_FIELDS,
    FieldSpec,
)

logger = logging.getLogger(__name__)

KIND_FIELD_ADDED = "field_added"
KIND_FIELD_MISSING = "field_missing"
KIND_TYPE_CHANGED = "type_changed"
KIND_API_VERSION_CHANGED = "api_version_changed"
API_VERSION_FIELD = "metadata.api"
MIN_FEATURES_TO_BLOCK = 5


@dataclass(frozen=True)
class DriftFinding:
    """One difference between the expected shape and what a page actually returned."""

    kind: str
    field: str | None
    expected: str | None
    observed: str | None
    blocking: bool


def json_type(value: Any) -> str:
    """Return the JSON type name of a value; bool is checked before the numbers."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return "unknown"


def check_features(
    features: list, expected: dict[str, FieldSpec] = EXPECTED_FIELDS
) -> list[DriftFinding]:
    """Compare one page of features with the expected schema and collect the findings."""
    kept = [feature for feature in features if isinstance(feature, dict)]
    if not kept:
        return []

    seen: dict[str, set[str]] = {}
    parent_seen = {"properties": 0, "geometry": 0}
    for feature in kept:
        for key, value in feature.items():
            seen.setdefault(key, set()).add(json_type(value))
        for parent in parent_seen:
            child = feature.get(parent)
            if isinstance(child, dict):
                parent_seen[parent] += 1
                for key, value in child.items():
                    seen.setdefault(f"{parent}.{key}", set()).add(json_type(value))

    findings: list[DriftFinding] = []
    for path, types in seen.items():
        if path not in expected:
            findings.append(
                DriftFinding(KIND_FIELD_ADDED, path, None, "|".join(sorted(types)), False)
            )

    may_block = len(kept) >= MIN_FEATURES_TO_BLOCK
    for path, spec in expected.items():
        if path in seen:
            continue
        parent, separator, _ = path.partition(".")
        if separator and parent_seen[parent] == 0:
            continue
        findings.append(
            DriftFinding(
                KIND_FIELD_MISSING,
                path,
                "|".join(spec.types),
                None,
                spec.required and may_block,
            )
        )

    for path, spec in expected.items():
        types = seen.get(path)
        if not types or types <= set(spec.types):
            continue
        allowed_real = set(spec.types) - {"null"}
        if types & allowed_real:
            continue
        findings.append(
            DriftFinding(
                KIND_TYPE_CHANGED,
                path,
                "|".join(spec.types),
                "|".join(sorted(types)),
                spec.required and may_block,
            )
        )

    findings.sort(key=lambda finding: (finding.kind, finding.field or ""))
    return findings


def check_api_version(observed: Any, last_seen: str) -> DriftFinding | None:
    """Return a non-blocking finding when the API version changed, else None."""
    if not isinstance(observed, str) or not observed or observed == last_seen:
        return None
    return DriftFinding(KIND_API_VERSION_CHANGED, API_VERSION_FIELD, last_seen, observed, False)


_INSERT_FINDING = """
    INSERT INTO ops.schema_drift_events (run_id, kind, field, expected, observed)
    SELECT %(run_id)s::uuid, %(kind)s::text, %(field)s::text, %(expected)s::text,
           %(observed)s::text
    WHERE NOT EXISTS (
        SELECT 1 FROM ops.schema_drift_events
        WHERE run_id = %(run_id)s::uuid
          AND kind = %(kind)s::text
          AND field IS NOT DISTINCT FROM %(field)s::text
    )
"""


def read_last_seen_version(conn: psycopg.Connection) -> str:
    """Return the API version of the newest version-change row, or the expected one."""
    row = conn.execute(
        """
        SELECT observed FROM ops.schema_drift_events
        WHERE kind = %s
        ORDER BY drift_id DESC
        LIMIT 1
        """,
        (KIND_API_VERSION_CHANGED,),
    ).fetchone()
    if row is None or row[0] is None:
        return EXPECTED_API_VERSION
    return row[0]


def record_findings(conn: psycopg.Connection, run_id: UUID, findings: list[DriftFinding]) -> int:
    """Store one row per finding, skipping a finding already stored for this run; no commit."""
    inserted = 0
    for finding in findings:
        inserted += conn.execute(
            _INSERT_FINDING,
            {
                "run_id": run_id,
                "kind": finding.kind,
                "field": finding.field,
                "expected": finding.expected,
                "observed": finding.observed,
            },
        ).rowcount
    return inserted


def check_page(conn: psycopg.Connection, run_id: UUID, page: dict) -> list[DriftFinding]:
    """Check one page, store its findings and raise when a required field is in trouble."""
    features = page.get("features")
    if not isinstance(features, list):
        features = []

    findings = check_features(features)
    metadata = page.get("metadata")
    if isinstance(metadata, dict):
        version = check_api_version(metadata.get("api"), read_last_seen_version(conn))
        if version is not None:
            findings.append(version)
    else:
        logger.debug("Page without metadata; skipping the API version check")
    findings.sort(key=lambda finding: (finding.kind, finding.field or ""))

    if not findings:
        return []

    with conn.transaction():
        inserted = record_findings(conn, run_id, findings)
    if inserted:
        pairs = ", ".join(f"{finding.kind}:{finding.field}" for finding in findings)
        logger.warning("Recorded %s new drift findings; page findings: %s", inserted, pairs)

    blocking = [finding for finding in findings if finding.blocking]
    if blocking:
        records = sum(1 for feature in features if isinstance(feature, dict))
        details = ", ".join(
            f"{finding.field} is {'missing' if finding.kind == KIND_FIELD_MISSING else 'retyped'}"
            for finding in blocking
        )
        logger.error("API response changed: %s in all %s records of the page", details, records)
        raise SchemaDriftError(
            f"API response changed: {details} in all {records} records of the page"
        )
    return findings
