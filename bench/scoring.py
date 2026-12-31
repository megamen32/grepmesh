"""Rank ground-truth corpus documents in a source-normalized result list."""

from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class Ranks:
    evidence: tuple[int | None, ...]
    first: int | None
    complete: int | None


def rank_evidence(evidence: Sequence[str], returned: Sequence[str]) -> Ranks:
    """Return one-based raw ranks; None means missing from the supplied list.

    Evidence keeps gold order. Complete is the rank at which all required
    documents have appeared, not merely the rank of the first join leg.
    Repeated hits still occupy result slots; each document's first hit counts.
    """
    if not evidence or "" in evidence or len(set(evidence)) != len(evidence):
        raise ValueError("expected nonempty, unique evidence IDs")
    positions: dict[str, int] = {}
    for rank, doc in enumerate(returned, 1):
        positions.setdefault(doc, rank)
    ranks = tuple(positions.get(doc) for doc in evidence)
    found = [rank for rank in ranks if rank is not None]
    return Ranks(ranks, min(found, default=None),
                 max(found) if len(found) == len(ranks) else None)
