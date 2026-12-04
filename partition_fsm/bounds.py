"""Partition-key bounds and overlap / coverage-gap mathematics.

The module is intentionally database-free: it only describes the key domain of
a partition (range / list / hash) and answers the questions the visibility
analysis needs:

* does a key fall inside a bound (``covers``);
* do two visible partitions overlap (``overlap``);
* which parts of the parent key domain are not covered (``range_gaps``).

All numeric arithmetic is deterministic and works on Python 3.8.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


@dataclass
class Overlap:
    """Result of intersecting two partition bounds."""

    description: str
    intersection: Optional["Bound"] = None
    common_keys: List[Any] = field(default_factory=list)
    fraction_a: Optional[float] = None
    fraction_b: Optional[float] = None
    estimated: bool = True


class Bound:
    """Base class for partition key bounds."""

    kind = "bound"
    column = "k"

    def covers(self, key: Any) -> bool:
        raise NotImplementedError

    def overlap(self, other: "Bound") -> Optional[Overlap]:
        raise NotImplementedError

    def size(self) -> float:
        """A relative measure of the key space covered by this bound."""
        return 1.0

    def label(self) -> str:
        return self.kind

    def to_dict(self) -> Dict[str, Any]:
        raise NotImplementedError


@dataclass
class RangeBound(Bound):
    """Numeric/orderable range, defaulting to half-open ``[lo, hi)``."""

    lo: Any = None
    hi: Any = None
    lo_inclusive: bool = True
    hi_inclusive: bool = False
    column: str = "k"
    kind: str = "range"

    def covers(self, key: Any) -> bool:
        lower_ok = key >= self.lo if self.lo_inclusive else key > self.lo
        upper_ok = key <= self.hi if self.hi_inclusive else key < self.hi
        return bool(lower_ok and upper_ok)

    def size(self) -> float:
        if is_number(self.lo) and is_number(self.hi):
            count = self.hi - self.lo
            if self.hi_inclusive:
                count += 1
            if not self.lo_inclusive:
                count -= 1
            return float(max(count, 0))
        # Non-numeric key domains (e.g. date strings) have no numeric width;
        # callers fall back to key-based analysis instead of fractions.
        return 0.0

    def label(self) -> str:
        left = "[" if self.lo_inclusive else "("
        right = "]" if self.hi_inclusive else ")"
        return "range[%s]%s%s, %s%s" % (
            self.column,
            left,
            self.lo,
            self.hi,
            right,
        )

    def intersect_range(self, other: "RangeBound") -> Optional["RangeBound"]:
        if self.lo > other.lo:
            new_lo, new_lo_inc = self.lo, self.lo_inclusive
        elif other.lo > self.lo:
            new_lo, new_lo_inc = other.lo, other.lo_inclusive
        else:
            new_lo = self.lo
            new_lo_inc = bool(self.lo_inclusive and other.lo_inclusive)

        if self.hi < other.hi:
            new_hi, new_hi_inc = self.hi, self.hi_inclusive
        elif other.hi < self.hi:
            new_hi, new_hi_inc = other.hi, other.hi_inclusive
        else:
            new_hi = self.hi
            new_hi_inc = bool(self.hi_inclusive and other.hi_inclusive)

        if new_lo > new_hi:
            return None
        if new_lo == new_hi and not (new_lo_inc and new_hi_inc):
            return None
        return RangeBound(
            lo=new_lo,
            hi=new_hi,
            lo_inclusive=new_lo_inc,
            hi_inclusive=new_hi_inc,
            column=self.column,
        )

    def overlap(self, other: Bound) -> Optional[Overlap]:
        if isinstance(other, RangeBound):
            inter = self.intersect_range(other)
            if inter is None:
                return None
            size_self = self.size()
            size_other = other.size()
            size_inter = inter.size()
            numeric = is_number(self.lo) and is_number(self.hi)
            return Overlap(
                description="%s ∩ %s = %s" % (self.label(), other.label(), inter.label()),
                intersection=inter,
                fraction_a=(size_inter / size_self if numeric and size_self else None),
                fraction_b=(size_inter / size_other if numeric and size_other else None),
                estimated=True,
            )
        if isinstance(other, ListBound):
            common = [value for value in other.values if self.covers(value)]
            if not common:
                return None
            inter = ListBound(values=tuple(common), column=self.column)
            return Overlap(
                description="%s ∩ list{%s} = %s"
                % (self.label(), ",".join(str(v) for v in other.values), inter.label()),
                intersection=inter,
                common_keys=list(common),
                fraction_a=(len(common) / len(other.values) if other.values else None),
                fraction_b=(len(common) / len(other.values) if other.values else None),
                estimated=False,
            )
        if isinstance(other, HashBound):
            return other.overlap(self)
        return None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "type": "range",
            "column": self.column,
            "lo": self.lo,
            "hi": self.hi,
            "lo_inclusive": self.lo_inclusive,
            "hi_inclusive": self.hi_inclusive,
        }


@dataclass
class ListBound(Bound):
    """Enumerated partition key values."""

    values: Tuple[Any, ...] = field(default_factory=tuple)
    column: str = "k"
    kind: str = "list"

    def covers(self, key: Any) -> bool:
        return key in self.values

    def size(self) -> float:
        return float(len(self.values))

    def label(self) -> str:
        preview = ",".join(str(v) for v in self.values[:8])
        if len(self.values) > 8:
            preview += ",..."
        return "list[%s]{%s}" % (self.column, preview)

    def overlap(self, other: Bound) -> Optional[Overlap]:
        if isinstance(other, ListBound):
            seen = set()
            common: List[Any] = []
            for value in self.values:
                if value in other.values and value not in seen:
                    seen.add(value)
                    common.append(value)
            if not common:
                return None
            inter = ListBound(values=tuple(common), column=self.column)
            return Overlap(
                description="%s ∩ %s = %s" % (self.label(), other.label(), inter.label()),
                intersection=inter,
                common_keys=common,
                fraction_a=(len(common) / len(self.values) if self.values else None),
                fraction_b=(len(common) / len(other.values) if other.values else None),
                estimated=False,
            )
        if isinstance(other, RangeBound):
            return other.overlap(self)
        if isinstance(other, HashBound):
            common = [value for value in self.values if other.covers(value)]
            if not common:
                return None
            return Overlap(
                description="%s ∩ %s, common=%s"
                % (self.label(), other.label(), ",".join(str(v) for v in common)),
                common_keys=common,
                fraction_a=(len(common) / len(self.values) if self.values else None),
                fraction_b=(len(common) / max(other.modulus, 1) / other.modulus * len(self.values)),
                estimated=True,
            )
        return None

    def to_dict(self) -> Dict[str, Any]:
        return {"type": "list", "column": self.column, "values": list(self.values)}


@dataclass
class HashBound(Bound):
    """Simple integer hash partition: ``key % modulus == remainder``."""

    modulus: int = 1
    remainder: int = 0
    column: str = "k"
    kind: str = "hash"

    def covers(self, key: Any) -> bool:
        return is_number(key) and int(key) % self.modulus == self.remainder

    def size(self) -> float:
        return 1.0 / max(self.modulus, 1)

    def label(self) -> str:
        return "hash[%s] mod %d = %d" % (self.column, self.modulus, self.remainder)

    def overlap(self, other: Bound) -> Optional[Overlap]:
        if isinstance(other, HashBound):
            if self.modulus == other.modulus:
                if self.remainder != other.remainder:
                    return None
                return Overlap(
                    description="%s overlaps %s (identical remainder)"
                    % (self.label(), other.label()),
                    intersection=self,
                    fraction_a=1.0,
                    fraction_b=1.0,
                    estimated=False,
                )
            return Overlap(
                description="cross-modulus hash bounds %s vs %s may overlap"
                % (self.label(), other.label()),
                fraction_a=None,
                fraction_b=None,
                estimated=True,
            )
        if isinstance(other, RangeBound):
            return other.overlap(self)
        if isinstance(other, ListBound):
            return other.overlap(self)
        return None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "type": "hash",
            "column": self.column,
            "modulus": self.modulus,
            "remainder": self.remainder,
        }


class ScenarioError(ValueError):
    """Raised when a scenario document is malformed."""


def parse_bound(data: Any, column: Optional[str] = None) -> Bound:
    """Parse a bound dict (or pass through an existing :class:`Bound`)."""
    if isinstance(data, Bound):
        return data
    if not isinstance(data, dict):
        raise ScenarioError("partition bound must be an object, got %r" % (data,))
    kind = data.get("type", "range")
    col = data.get("column", column or "k")
    if kind == "range":
        if "lo" not in data or "hi" not in data:
            raise ScenarioError("range bound requires 'lo' and 'hi': %r" % (data,))
        return RangeBound(
            lo=data["lo"],
            hi=data["hi"],
            lo_inclusive=bool(data.get("lo_inclusive", True)),
            hi_inclusive=bool(data.get("hi_inclusive", False)),
            column=col,
        )
    if kind == "list":
        values = data.get("values", [])
        if not isinstance(values, (list, tuple)):
            raise ScenarioError("list bound requires 'values' array: %r" % (data,))
        return ListBound(values=tuple(values), column=col)
    if kind == "hash":
        return HashBound(
            modulus=int(data.get("modulus", 1)),
            remainder=int(data.get("remainder", 0)),
            column=col,
        )
    raise ScenarioError("unknown bound type %r" % (kind,))


def _half_open_coords(bound: RangeBound) -> Tuple[float, float]:
    """Best-effort conversion to continuous half-open ``[start, end)``."""
    start = bound.lo
    end = bound.hi
    if is_number(start) and not bound.lo_inclusive and isinstance(start, int):
        start = start + 1
    if is_number(end) and bound.hi_inclusive and isinstance(end, int):
        end = end + 1
    return start, end


def range_gaps(domain: RangeBound, visible: List[RangeBound]) -> List[RangeBound]:
    """Return the ranges inside ``domain`` not covered by ``visible``."""
    domain_start, domain_end = _half_open_coords(domain)
    intervals: List[Tuple[float, float]] = []
    for bound in visible:
        start, end = _half_open_coords(bound)
        if end <= domain_start or start >= domain_end:
            continue
        intervals.append((max(start, domain_start), min(end, domain_end)))
    intervals.sort(key=lambda item: (item[0], item[1]))

    merged: List[List[float]] = []
    for start, end in intervals:
        if merged and start <= merged[-1][1]:
            if end > merged[-1][1]:
                merged[-1][1] = end
        else:
            merged.append([start, end])

    gaps: List[RangeBound] = []
    cursor = domain_start
    for start, end in merged:
        if start > cursor:
            gaps.append(
                RangeBound(lo=cursor, hi=start, lo_inclusive=True,
                           hi_inclusive=False, column=domain.column)
            )
        if end > cursor:
            cursor = end
    if cursor < domain_end:
        gaps.append(
            RangeBound(lo=cursor, hi=domain_end, lo_inclusive=True,
                       hi_inclusive=False, column=domain.column)
        )
    return gaps


def missing_list_values(domain: ListBound, visible_bounds: List[Bound]) -> List[Any]:
    """Return expected list values that no visible bound covers."""
    return [value for value in domain.values if not any(bound.covers(value) for bound in visible_bounds)]
