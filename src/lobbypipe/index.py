"""Counted cells, one per family and value.

Contract
--------
``KINDS``
    Ordered tuple of the queryable families: [lobby, state, heldb, seatb, staleb].
``BANDS``
    For each folded family the source field, the fold edges and the published
    codes.  The third folded family is folded over held + grace.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.  A folded family
    goes through its published fold, so a key never depends on how the record
    was spelled.
``RANK_FIELD`` / ``RANK_SIGN``
    The published dispatch order: held highest first, then the identifier.
``TOP``
    Number of leading identifiers a key keeps; equal to the largest accepted
    result size.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters: one ``index_ops`` unit per
    family and one ``version`` step per record.  A key keeps the ``TOP`` best
    ranked identifiers, best first.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    ``{"n": 0, "top": []}`` for a key that was never seen.  Returns a fresh
    mapping and a fresh list.
``Index.entries() -> int`` / ``Index.keys() -> [(kind, value), ...]``
    Number of stored keys and the sorted key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Deterministic encoding: keys in sorted order, counters and the ranked head
    only.  A loaded index answers exactly like the one it came from.
"""

from __future__ import annotations

import zlib

from .ingest import ID_FIELD, bump

KINDS = ('lobby', 'state', 'heldb', 'seatb', 'staleb')
KIND_INDEX = {kind: position for position, kind in enumerate(KINDS)}
TOP = 6
HEADER = b"LDI1"

BANDS = {
    'heldb': ('held', (20, 60, 100), ('h0', 'h1', 'h2', 'h3')),
    'seatb': ('seat', (2, 4, 7), ('s0', 's1', 's2', 's3')),
}
CMP_KIND = 'staleb'
CMP_MODE = 'add'
CMP_FIELDS = ('held', 'grace')
CMP_EDGES = (40, 100, 140)
CMP_CODES = ('y0', 'y1', 'y2', 'y3')

RANK_FIELD = 'held'
RANK_SIGN = -1


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is not None:
        source, edges, codes = rule
        return _band(int(record[source]), edges, codes)
    if kind == CMP_KIND:
        if CMP_MODE == "mul":
            value = int(record[CMP_FIELDS[0]]) * int(record[CMP_FIELDS[1]])
        else:
            value = int(record[CMP_FIELDS[0]]) + int(record[CMP_FIELDS[1]])
        return _band(value, CMP_EDGES, CMP_CODES)
    return record[kind]


def rank_of(record):
    """Published dispatch rank of one record, identifier included."""
    return (RANK_SIGN * int(record[RANK_FIELD]), record[ID_FIELD])


def _offer(head, record):
    """Keep the ``TOP`` best ranked identifiers, best first."""
    entry = rank_of(record)
    for _rank, known in head:
        if known == entry[1]:
            return
    if len(head) < TOP:
        head.append(entry)
        head.sort()
    elif entry < head[-1]:
        head[-1] = entry
        head.sort()


def _leb(number):
    """Unsigned LEB128 encoding of a non-negative integer."""
    out = bytearray()
    while True:
        byte = number & 0x7F
        number >>= 7
        if number:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _uleb(buf, pos):
    """Read one unsigned LEB128 integer, returning ``(value, new_pos)``."""
    result = 0
    shift = 0
    while True:
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7


def _put_string(out, text):
    raw = text.encode("utf-8")
    out += _leb(len(raw))
    out += raw


def _get_string(buf, pos):
    length, pos = _uleb(buf, pos)
    text = buf[pos:pos + length].decode("utf-8")
    return text, pos + length


def build_payload(index, cache_entries=()):
    """Order-free compact payload shared by the dump and the snapshot.

    Identifiers live once in a sorted string table; heads and cache rows point
    at table positions, so the byte output never depends on ingest order.
    Returns ``(strings, cells, cache_rows)`` where each row is
    ``[kind_index, value, n, [tick, ...]]`` and cell ticks are table positions.
    """
    table = set()
    cells = []
    for (kind, value), cell in index._stats.items():
        ticks = [tick for _rank, tick in cell[1]]
        table.update(ticks)
        cells.append([KIND_INDEX[kind], value, int(cell[0]), ticks])
    cells.sort(key=lambda item: (item[0], item[1]))

    cache_rows = []
    for kind, value, n, top in cache_entries:
        table.update(top)
        cache_rows.append([KIND_INDEX[kind], value, int(n), list(top)])
    cache_rows.sort(key=lambda item: (item[0], item[1]))

    strings = sorted(table)
    table_index = {tick: position for position, tick in enumerate(strings)}
    cell_rows = [[kind, value, n, [table_index[tick] for tick in ticks]]
                 for kind, value, n, ticks in cells]
    cache_indexed = [[kind, value, n, [table_index[tick] for tick in ticks]]
                     for kind, value, n, ticks in cache_rows]
    return strings, cell_rows, cache_indexed


def _put_row(out, row):
    kind, value, n, positions = row
    out.append(kind)
    _put_string(out, value)
    out += _leb(n)
    out += _leb(len(positions))
    for position in positions:
        out += _leb(position)


def _get_row(buf, pos):
    kind = buf[pos]
    pos += 1
    value, pos = _get_string(buf, pos)
    n, pos = _uleb(buf, pos)
    length, pos = _uleb(buf, pos)
    positions = []
    for _ in range(length):
        position, pos = _uleb(buf, pos)
        positions.append(position)
    return [kind, value, n, positions], pos


def encode_body(payload):
    """Deterministic, order-free binary encoding of one compact payload."""
    strings, cells, cache_rows = payload
    out = bytearray()
    out += _leb(len(strings))
    for tick in strings:
        _put_string(out, tick)
    out += _leb(len(cells))
    for row in cells:
        _put_row(out, row)
    out += _leb(len(cache_rows))
    for row in cache_rows:
        _put_row(out, row)
    return zlib.compress(bytes(out), 9)


def decode_body(data):
    """Inverse of :func:`encode_body`; returns ``(cells, cache_rows, table)``."""
    buf = zlib.decompress(data)
    pos = 0
    count, pos = _uleb(buf, pos)
    strings = []
    for _ in range(count):
        tick, pos = _get_string(buf, pos)
        strings.append(tick)

    def rows():
        nonlocal pos
        length, pos = _uleb(buf, pos)
        out = []
        for _ in range(length):
            row, pos = _get_row(buf, pos)
            out.append(row)
        return out

    cells = rows()
    cache_rows = rows()
    return cells, cache_rows, strings


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}
        self.version = 0

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record)
        self.version += 1

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": [tick for _rank, tick in cell[1]]}

    def dump(self, meter=None):
        payload = build_payload(self)
        return HEADER + encode_body(payload)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        cells, _cache_rows, strings = decode_body(data[len(HEADER):])
        instance = cls()
        for kind_index, value, n, top in cells:
            kind = KINDS[kind_index]
            instance._stats[(kind, value)] = [
                int(n), [(0, strings[pos]) for pos in top]]
        return instance
