"""Duplicate-row and missing-partition analysis for slice visibility sets."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .bounds import ListBound, RangeBound, range_gaps, missing_list_values
from .model import PartitionSpec, TableSpec, VisiblePartition


MAX_KEY_SAMPLES = 20


@dataclass
class DuplicateFinding:
    tick: int
    parent_id: str
    partition_a: str
    partition_b: str
    overlap_label: str
    duplicate_keys: List[Any] = field(default_factory=list)
    duplicate_row_count: int = 0
    exact: bool = False
    estimated: bool = True
    rows_in_overlap_a: Optional[int] = None
    rows_in_overlap_b: Optional[int] = None
    scope: str = "slice"  # slice | snapshot
    query_id: Optional[str] = None
    reason: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tick": self.tick,
            "scope": self.scope,
            "query_id": self.query_id,
            "parent_id": self.parent_id,
            "partition_a": self.partition_a,
            "partition_b": self.partition_b,
            "overlap": self.overlap_label,
            "duplicate_row_count": self.duplicate_row_count,
            "exact": self.exact,
            "estimated": self.estimated,
            "duplicate_keys": self.duplicate_keys[:MAX_KEY_SAMPLES],
            "duplicate_key_total": len(self.duplicate_keys),
            "rows_in_overlap_a": self.rows_in_overlap_a,
            "rows_in_overlap_b": self.rows_in_overlap_b,
            "reason": self.reason,
        }


@dataclass
class MissingFinding:
    tick: int
    parent_id: str
    kind: str  # coverage_gap | expected_absent
    label: str
    reason: str
    bound: Optional[Dict[str, Any]] = None
    partition_id: Optional[str] = None
    missing_keys: List[Any] = field(default_factory=list)
    estimated_rows: int = 0
    scope: str = "slice"
    query_id: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tick": self.tick,
            "scope": self.scope,
            "query_id": self.query_id,
            "parent_id": self.parent_id,
            "kind": self.kind,
            "partition_id": self.partition_id,
            "label": self.label,
            "bound": self.bound,
            "missing_keys": self.missing_keys[:MAX_KEY_SAMPLES],
            "missing_key_total": len(self.missing_keys),
            "estimated_rows": self.estimated_rows,
            "reason": self.reason,
        }


def _sorted_keys(keys: List[Any]) -> List[Any]:
    return sorted(keys, key=lambda value: (type(value).__name__, str(value)))


def find_duplicates(
    tick: int,
    parent_id: str,
    visible: List[VisiblePartition],
    partitions: Dict[str, PartitionSpec],
    scope: str = "slice",
    query_id: Optional[str] = None,
) -> List[DuplicateFinding]:
    findings: List[DuplicateFinding] = []
    for index_a in range(len(visible)):
        for index_b in range(index_a + 1, len(visible)):
            view_a = visible[index_a]
            view_b = visible[index_b]
            if view_a.bound is None or view_b.bound is None:
                continue
            spec_a = partitions.get(view_a.partition_id)
            spec_b = partitions.get(view_b.partition_id)
            overlap = view_a.bound.overlap(view_b.bound)
            if overlap is None:
                continue

            keys_a = list(spec_a.keys) if spec_a is not None else list(view_a.keys)
            keys_b = list(spec_b.keys) if spec_b is not None else list(view_b.keys)
            common = _sorted_keys(set(keys_a) & set(keys_b))

            if common:
                findings.append(
                    DuplicateFinding(
                        tick=tick,
                        parent_id=parent_id,
                        partition_a=view_a.partition_id,
                        partition_b=view_b.partition_id,
                        overlap_label=overlap.description,
                        duplicate_keys=common,
                        duplicate_row_count=len(common),
                        exact=True,
                        estimated=False,
                        scope=scope,
                        query_id=query_id,
                        reason=(
                            "两个可见分区的键集合在重叠区间包含相同键，"
                            "查询会把同一行扫描/返回两次"
                        ),
                    )
                )
                continue

            rows_a = spec_a.row_count if spec_a is not None else view_a.row_count
            rows_b = spec_b.row_count if spec_b is not None else view_b.row_count
            overlap_a = (
                round(rows_a * overlap.fraction_a)
                if overlap.fraction_a is not None and rows_a
                else None
            )
            overlap_b = (
                round(rows_b * overlap.fraction_b)
                if overlap.fraction_b is not None and rows_b
                else None
            )
            double_scanned = 0
            if overlap_a is not None:
                double_scanned += overlap_a
            if overlap_b is not None:
                double_scanned += overlap_b
            findings.append(
                DuplicateFinding(
                    tick=tick,
                    parent_id=parent_id,
                    partition_a=view_a.partition_id,
                    partition_b=view_b.partition_id,
                    overlap_label=overlap.description,
                    duplicate_keys=list(overlap.common_keys),
                    duplicate_row_count=double_scanned,
                    exact=False,
                    estimated=True,
                    rows_in_overlap_a=overlap_a,
                    rows_in_overlap_b=overlap_b,
                    scope=scope,
                    query_id=query_id,
                    reason=(
                        "分区边界重叠且未提供完整键集合，按边界宽度与行数估算"
                        "双重扫描行数；存在重复分区路由窗口"
                    ),
                )
            )
    return findings


def _row_density(visible: List[VisiblePartition], partitions: Dict[str, PartitionSpec]) -> float:
    total_rows = 0
    total_width = 0.0
    for view in visible:
        spec = partitions.get(view.partition_id)
        rows = spec.row_count if spec is not None else view.row_count
        if not rows:
            continue
        if view.bound is None:
            continue
        width = view.bound.size()
        if width and width > 0:
            total_rows += rows
            total_width += width
    if total_width <= 0:
        return 0.0
    return total_rows / total_width


def find_missing(
    tick: int,
    table: TableSpec,
    visible: List[VisiblePartition],
    partitions: Dict[str, PartitionSpec],
    scope: str = "slice",
    query_id: Optional[str] = None,
) -> List[MissingFinding]:
    findings: List[MissingFinding] = []
    visible_ids = {view.partition_id for view in visible}

    for expected_id in table.expected_partitions:
        if expected_id not in visible_ids:
            spec = partitions.get(expected_id)
            findings.append(
                MissingFinding(
                    tick=tick,
                    parent_id=table.id,
                    kind="expected_absent",
                    partition_id=expected_id,
                    label="expected partition %s is not queryable" % expected_id,
                    reason="期望挂载的分区不在当前可查询集合中（attach 失败/未完成或已 detach）",
                    bound=(spec.bound.to_dict() if spec and spec.bound else None),
                    estimated_rows=spec.row_count if spec else 0,
                    scope=scope,
                    query_id=query_id,
                )
            )

    domain = table.domain
    if domain is None:
        return findings

    if isinstance(domain, RangeBound):
        range_visible = [view.bound for view in visible if isinstance(view.bound, RangeBound)]
        gaps = range_gaps(domain, range_visible)
        density = _row_density(visible, partitions)
        for gap in gaps:
            estimated = round(gap.size() * density) if density else 0
            findings.append(
                MissingFinding(
                    tick=tick,
                    parent_id=table.id,
                    kind="coverage_gap",
                    label="uncovered range %s" % gap.label(),
                    reason="父表键域存在没有任何可见分区覆盖的区间，查询会漏掉该范围的数据",
                    bound=gap.to_dict(),
                    estimated_rows=estimated,
                    scope=scope,
                    query_id=query_id,
                )
            )
    elif isinstance(domain, ListBound):
        missing_values = missing_list_values(domain, [view.bound for view in visible])
        if missing_values:
            findings.append(
                MissingFinding(
                    tick=tick,
                    parent_id=table.id,
                    kind="coverage_gap",
                    label="uncovered list values %s" % ",".join(str(v) for v in missing_values[:8]),
                    reason="父表枚举键域中存在没有任何可见分区覆盖的值",
                    bound=domain.to_dict(),
                    missing_keys=_sorted_keys(missing_values),
                    estimated_rows=0,
                    scope=scope,
                    query_id=query_id,
                )
            )
    return findings


def drift(
    snapshot_ids: List[str],
    current_ids: List[str],
) -> Dict[str, List[str]]:
    """Compare a stale snapshot topology with the current committed topology."""
    snapshot_set = set(snapshot_ids)
    current_set = set(current_ids)
    return {
        "stale_visible": _sorted_keys(snapshot_set - current_set),
        "stale_missing": _sorted_keys(current_set - snapshot_set),
    }
