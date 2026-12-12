"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    Every name a summary carries.  A summary that misses a name, or carries an
    extra one, is not a summary.
``COUNTER_MAP``
    Summary names filled straight from the pipeline counters.
``build(answers, truth=None, metrics=None) -> dict``
    ``truth`` maps a probe id to ``(total, head)``.  ``matched`` counts the
    answers that match it exactly and ``match_share`` is that count divided by
    the number of answers (``0.0`` when nothing was answered).
    ``dropped_by_reason`` is the refusal breakdown by reason code.  ``digest``
    covers the answers in identifier order, so two passes over the same answers
    agree however the probes arrived.
"""

from __future__ import annotations

import hashlib

FIELDS = ('published', 'kept', 'dropped', 'dropped_by_reason', 'lookups',
          'answered', 'refused', 'matched', 'match_share', 'intake_cost',
          'index_cost', 'lookup_cost', 'reads', 'warm', 'cold', 'cells',
          'digest', 'bytes')

COUNTER_MAP = {'published': 'rows_seen', 'kept': 'accepted',
               'dropped': 'rejected', 'lookups': 'requests_seen',
               'answered': 'answered', 'refused': 'refused',
               'intake_cost': 'ingest_ops', 'index_cost': 'index_ops',
               'lookup_cost': 'query_ops', 'reads': 'index_reads',
               'warm': 'cache_hits', 'cold': 'cache_misses'}

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _ratio(numerator, denominator):
    return float(numerator) / float(denominator) if denominator else 0.0


def digest_of(answers):
    """Deterministic digest over the answers in identifier order."""
    lines = ["%s|%d|%s" % (
        answer["rid"], int(answer["total"]), ",".join(answer["head"]))
        for answer in sorted(answers, key=lambda item: item["rid"])]
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    truth = truth or {}
    matched = 0
    for answer in answers:
        wanted = truth.get(answer["rid"])
        if wanted is None:
            continue
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            matched += 1

    def value(field):
        counter = COUNTER_MAP.get(field)
        if counter is None:
            return 0
        return int(metrics.get(counter, 0))

    summary = {field: value(field) for field in FIELDS}
    summary[REASONS] = dict(sorted(metrics.get("reason_counts", {}).items()))
    summary[KEYS_FIELD] = int(metrics.get("keys", 0))
    summary[MATCHED] = matched
    summary[SHARE] = _ratio(matched, len(answers))
    summary[DIGEST] = digest_of(answers)
    summary[BYTES] = int(metrics.get("bytes", 0))
    return summary
