"""Bounded store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store bound to one index, keeping at most ``capacity`` entries and dropping
    the entry that was read or written longest ago.  Capacity 0 keeps nothing;
    capacity 1 keeps only the most recently stored entry.  An entry filled
    before the index changed counts as absent.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    One ``query_ops`` unit per call plus ``cache_hits`` / ``cache_misses``.
    Returns fresh copies.
``store(kind, value, stat, meter=None) -> None``
    Stores copies of ``stat`` stamped with the current index version.
``peek(kind, value) -> dict | None``
    Reads without touching the age order or the metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in sorted ``(kind, value)`` order.
``dump() -> bytes``
    Deterministic encoding of :meth:`entries`.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 28
HEADER = b"LDC1"


class Cache:
    """Store of per-key counters, keyed by the full ``(family, value)`` pair."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        # key -> {"version": int, "kind": str, "stat": {"n": int, "top": list}}
        self._items = OrderedDict()

    def _live(self, key):
        slot = self._items.get(key)
        if slot is None:
            return None
        if slot["version"] != self._index.version:
            # Stale: the index changed after the entry was filled.
            del self._items[key]
            return None
        return slot

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        key = (kind, value)
        slot = self._live(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        stat = slot["stat"]
        return {"n": int(stat["n"]), "top": list(stat["top"])}

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = (kind, value)
        self._items[key] = {
            "version": self._index.version,
            "kind": kind,
            "stat": {"n": int(stat["n"]), "top": list(stat["top"])},
        }
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._live((kind, value))
        if slot is None:
            return None
        stat = slot["stat"]
        return {"n": int(stat["n"]), "top": list(stat["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        live = []
        for key in list(self._items):
            slot = self._live(key)
            if slot is None:
                continue
            stat = slot["stat"]
            live.append((slot["kind"], key[1], int(stat["n"]), list(stat["top"])))
        live.sort(key=lambda item: (item[0], item[1]))
        return live

    def dump(self, meter=None):
        payload = [[kind, value, n, top] for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")
