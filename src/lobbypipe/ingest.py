"""Intake for the 开局准备与锁定 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: ('tick', 'lobby', 'state', 'held', 'seat', 'grace').
``FACETS``
    The queryable families: ('lobby', 'state', 'heldb', 'seatb', 'staleb').  The two
    spelled families are read with the record rule; the three folded families carry a
    published code set and never depend on how a record was spelled.
``normalize_record(raw, meter=None) -> dict``
    Canonical record with exactly the keys in :data:`SCHEMA`.  The identifier
    keeps its case, a spelled family loses surrounding blanks and case, a code
    family belongs to its published set and a numeric field is an integer inside
    its range.  Anything else raises :class:`Rejected`.
``normalize_request(raw, meter=None) -> dict``
    Canonical probe with ``rid``, ``facet``, ``key`` and ``want``; the key is
    folded through the same rule the family uses on records.
``ingest_batch(rows, meter=None, seen=None)`` /
``request_batch(requests, meter=None)``
    Split one batch into parsed items and refused ones, keeping the position and
    the reason of every refusal.  A repeated identity -- tick -- is refused as
    ``duplicate:tick``.

Cost model
----------
A field costs one ``ingest_ops`` unit and a kept record one more for the
duplicate check.  A refusal is charged for the fields read up to the failing
one; a non-mapping carries no field reads.  Parsing a probe is not charged.
"""

from __future__ import annotations

import string

SCHEMA = ('tick', 'lobby', 'state', 'held', 'seat', 'grace')
FACETS = ('lobby', 'state', 'heldb', 'seatb', 'staleb')
MAX_HEAD = 6
MAX_ID = 18
MAX_WANT = 6
ID_FIELD = 'tick'
IDENTITY = (('tick',))

RULES = {
    'tick': ('token', 18),
    'lobby': ('word', 16),
    'state': ('code', ('waiting', 'ready', 'locked', 'left')),
    'held': ('int', 0, 120),
    'seat': ('int', 1, 8),
    'grace': ('int', 0, 30)
}
FACET_CODES = {
    'heldb': ('h0', 'h1', 'h2', 'h3'),
    'seatb': ('s0', 's1', 's2', 's3'),
    'staleb': ('y0', 'y1', 'y2', 'y3'),
}

_TOKEN = frozenset(string.ascii_letters + string.digits + "_-")
_WORD = frozenset(string.ascii_lowercase + string.digits + "_-")


class Rejected(ValueError):
    """Raised when a raw record or probe cannot be folded into its canonical form."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _token(value, field, limit):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip()
    if not 1 <= len(text) <= limit:
        raise Rejected("bad:" + field)
    if any(char not in _TOKEN for char in text):
        raise Rejected("bad:" + field)
    return text


def _word(value, field, limit):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip().lower()
    if not 1 <= len(text) <= limit:
        raise Rejected("bad:" + field)
    if any(char not in _WORD for char in text):
        raise Rejected("bad:" + field)
    return text


def _code(value, field, allowed):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip().lower()
    if text not in allowed:
        raise Rejected("bad:" + field)
    return text


def _int(value, field, low, high):
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("bad:" + field)
    if not low <= value <= high:
        raise Rejected("bad:" + field)
    return int(value)


_PARSERS = {
    "token": lambda value, field, spec: _token(value, field, spec[1]),
    "word": lambda value, field, spec: _word(value, field, spec[1]),
    "code": lambda value, field, spec: _code(value, field, spec[1]),
    "int": lambda value, field, spec: _int(value, field, spec[1], spec[2]),
}


def _read(name, value):
    """Fold one raw value through the rule published for its field."""
    spec = RULES[name]
    return _PARSERS[spec[0]](value, name, spec)


def normalize_record(raw, meter=None):
    """Fold one raw record into its canonical form, one charged field at a time."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        out[name] = _read(name, raw[name])
    return out


def _facet_field(facet):
    """The record field a family reads through, or ``None`` for a code family."""
    if facet in RULES:
        return facet
    if facet in FACET_CODES:
        return None
    raise Rejected("bad:facet")


def normalize_request(raw, meter=None):
    """Fold one raw probe into its canonical form."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    if "rid" not in raw:
        raise Rejected("missing:rid")
    rid = _token(raw["rid"], "rid", MAX_ID)
    if "facet" not in raw:
        raise Rejected("missing:facet")
    facet = _word(raw["facet"], "facet", 16)
    field = _facet_field(facet)
    if "key" not in raw:
        raise Rejected("missing:key")
    if field is not None:
        key = _read(field, raw["key"])
    else:
        key = _code(raw["key"], "key", FACET_CODES[facet])
    if "want" not in raw:
        raise Rejected("missing:want")
    want = _int(raw["want"], "want", 1, MAX_WANT)
    return {"rid": rid, "facet": facet, "key": key, "want": want}


def _identity(item):
    return tuple(item[name] for name in IDENTITY)


def _split(items, fold, seen):
    """Canonicalise one batch, keeping position and reason for every refusal."""
    accepted = []
    rejected = []
    for position, raw in enumerate(items):
        try:
            item = fold(raw)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
            continue
        identity = _identity(item)
        if identity in seen:
            rejected.append({"index": position, "reason": "duplicate:tick"})
            continue
        seen.add(identity)
        accepted.append(item)
    return {"accepted": accepted, "rejected": rejected}


def ingest_batch(rows, meter=None, seen=None):
    """Canonicalise a batch of records, dropping repeats and bad ones."""
    if seen is None:
        seen = set()

    def fold(raw):
        record = normalize_record(raw, meter)
        # One more unit for the duplicate check of a parseable record.
        bump(meter, "ingest_ops")
        return record

    return _split(list(rows), fold, seen)


def request_batch(requests, meter=None):
    """Canonicalise a batch of probes, dropping bad ones.  Parsing is free."""
    return _split(list(requests),
                  lambda raw: normalize_request(raw, meter), set())
