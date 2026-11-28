"""The USGS feature shape this pipeline expects (contract section 2).

Data only: one `FieldSpec` per dotted path inside one feature, with the JSON types
that field may have and whether every record must have it. "Required" mirrors the
silver NOT NULL columns and the quality rules R001, R002, R003, R004, R008, R009
and R011; every optional field also allows `null`.
"""

from dataclasses import dataclass

EXPECTED_API_VERSION = "2.8.4"


@dataclass(frozen=True)
class FieldSpec:
    """The JSON types one field may have, and whether every record must have it."""

    types: tuple[str, ...]
    required: bool


def _required(*types: str) -> FieldSpec:
    return FieldSpec(types, True)


def _optional(*types: str) -> FieldSpec:
    return FieldSpec((*types, "null"), False)


EXPECTED_FIELDS: dict[str, FieldSpec] = {
    "id": _required("string"),
    "type": _optional("string"),
    "properties": _required("object"),
    "geometry": _required("object"),
    "geometry.type": _optional("string"),
    "geometry.coordinates": _required("array"),
    "properties.time": _required("number"),
    "properties.updated": _required("number"),
    "properties.status": _required("string"),
    "properties.type": _required("string"),
    "properties.net": _required("string"),
    "properties.mag": _optional("number"),
    "properties.tz": _optional("number"),
    "properties.felt": _optional("number"),
    "properties.cdi": _optional("number"),
    "properties.mmi": _optional("number"),
    "properties.tsunami": _optional("number"),
    "properties.sig": _optional("number"),
    "properties.nst": _optional("number"),
    "properties.dmin": _optional("number"),
    "properties.rms": _optional("number"),
    "properties.gap": _optional("number"),
    "properties.place": _optional("string"),
    "properties.url": _optional("string"),
    "properties.detail": _optional("string"),
    "properties.alert": _optional("string"),
    "properties.code": _optional("string"),
    "properties.ids": _optional("string"),
    "properties.sources": _optional("string"),
    "properties.types": _optional("string"),
    "properties.magType": _optional("string"),
    "properties.title": _optional("string"),
}
