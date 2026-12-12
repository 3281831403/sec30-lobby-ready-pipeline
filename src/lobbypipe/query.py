"""Probe answering: turn canonical probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    Every family value is read through the store first; a miss reads the
    counters and fills the store.  ``total`` is the number of indexed records
    sharing that family value and ``head`` the first ``want`` identifiers in
    dispatch order.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per accepted probe, in input order.  ``cache=None`` reads the
    counters directly.

Cost model
----------
A stored read costs one ``query_ops`` unit.  A miss costs one more unit and one
``index_reads`` unit.  Folding a dirty spelling through its published rule is
part of the stored read and carries no extra charge.
"""

from __future__ import annotations

from .ingest import Rejected, bump


def answer(index, cache, request, meter=None):
    """Answer one canonical probe through the bounded store."""
    kind = request["facet"]
    value = request["key"]
    want = int(request["want"])

    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    if stat is None:
        if cache is not None:
            # One more unit for the counter read, then fill the store.
            bump(meter, "query_ops")
            bump(meter, "index_reads")
            stat = index.examine(kind, value, meter)
            cache.store(kind, value, stat, meter)
        else:
            bump(meter, "index_reads")
            stat = index.examine(kind, value, meter)
    return {"rid": request["rid"], "total": int(stat["n"]),
            "head": list(stat["top"])[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every accepted probe in input order, refusing the bad ones."""
    from . import ingest as ingest_module

    answers = []
    for raw in requests:
        try:
            request = ingest_module.normalize_request(raw)
        except Rejected:
            bump(meter, "refused")
            continue
        answers.append(answer(index, cache, request, meter))
    return answers
