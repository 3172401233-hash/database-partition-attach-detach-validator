"""Human-readable and JSON rendering for :class:`EngineResult`."""

from __future__ import annotations

import json
from typing import Any, Dict, List

from .engine import EngineResult


def _vp_short(view: Any) -> str:
    flags = []
    if view.source == "phase_gated":
        flags.append("GATED")
    if not view.ready:
        pending = []
        if not view.constraint_validated:
            pending.append("constraint")
        if not view.fk_switched:
            pending.append("fk")
        if view.indexes_pending:
            pending.append("index:" + ",".join(view.indexes_pending))
        flags.append("PENDING[" + "|".join(pending) + "]")
    flag_text = (" <%s>" % ",".join(flags)) if flags else ""
    return "%s(%s,%s)%s" % (
        view.partition_id,
        view.state,
        view.bound.label() if view.bound is not None else "no-bound",
        flag_text,
    )


def _format_record(record: Dict[str, Any]) -> str:
    event_type = record.get("type", "?")
    payload = record.get("payload") or {}
    if event_type == "LOCK_GRANTED":
        return "LOCK_GRANTED %s %s/%s holder=%s" % (
            record.get("lock_id"), record.get("relation"),
            record.get("mode"), record.get("holder"),
        )
    if event_type == "LOCK_WAIT":
        return "LOCK_WAIT %s blockers=%s" % (
            record.get("wait_id"), ",".join(record.get("blockers", [])),
        )
    bits = []
    for key in ("tx", "partition", "parent", "constraint", "index", "relation",
                "mode", "reason", "lock", "snapshot"):
        if key in payload:
            value = payload[key]
            if isinstance(value, (dict, list)):
                value = json.dumps(value, ensure_ascii=False)
            bits.append("%s=%s" % (key, value))
    if record.get("error"):
        bits.append("error=%s" % record["error"])
    return "%s %s" % (event_type, " ".join(bits)) if bits else event_type


def render_text(result: EngineResult) -> str:
    lines: List[str] = []
    summary = result.summary()
    lines.append("=" * 78)
    lines.append("分区 attach/detach 可见性状态机 — 推演报告（不连接数据库）")
    lines.append("=" * 78)
    lines.append("场景: %s" % (summary.get("scenario") or "<unnamed>"))
    lines.append("可见性模式: %s   时间片: 0..%d（共 %d 片）" % (
        summary["visibility_mode"], result.max_tick, summary["slice_count"]))
    lines.append(
        "异常时间片: 重复=%s 缺失=%s 未就绪=%s" % (
            _tick_list(summary["duplicate_ticks"]),
            _tick_list(summary["missing_ticks"]),
            _tick_list(summary["incomplete_ticks"]),
        )
    )
    lines.append(
        "计数: 重复发现 %d 条, 缺失发现 %d 条, 查询快照 %d 个, 事件事故 %s" % (
            summary["duplicate_finding_count"],
            summary["missing_finding_count"],
            summary["query_count"],
            summary["incident_counts"] or "{}",
        )
    )
    if result.errors:
        lines.append("回放错误: %d 条" % len(result.errors))
        for error in result.errors:
            lines.append("  [ERROR] %s" % error)
    lines.append("")

    lines.append("-" * 78)
    lines.append("一、每个时间片的可查询分区集合")
    lines.append("-" * 78)
    for slice_view in result.slices:
        lines.append("[t=%02d]" % slice_view.tick)
        for parent_id, views in slice_view.queryable.items():
            if not views:
                lines.append("  parent %s -> <空集合>" % parent_id)
                continue
            lines.append("  parent %s ->" % parent_id)
            for view in views:
                lines.append("    - %s" % _vp_short(view))
        if slice_view.locks:
            lock_text = "; ".join(
                "%s %s@%s holder=%s" % (
                    lock["lock_id"], lock["mode"], lock["relation"], lock["holder"]
                )
                for lock in slice_view.locks
            )
            lines.append("  锁: %s" % lock_text)
        for wait in slice_view.lock_waits:
            blockers = ", ".join(
                "%s(%s,%s)" % (b["holder"], b["mode"], b["lock_id"])
                for b in wait["blockers"]
            ) or "?"
            lines.append(
                "  [LOCK-WAIT] tx=%s 请求 %s/%s(purpose=%s) 被 %s 阻塞" % (
                    wait["tx"], wait["relation"], wait["mode"],
                    wait.get("purpose", ""), blockers,
                )
            )
        notable = [rec for rec in slice_view.events
                   if rec.get("type") not in ("TX_BEGIN",)]
        if notable:
            lines.append("  事件:")
            for record in notable:
                lines.append("    * %s" % _format_record(record))
        for finding in slice_view.duplicates:
            keys = ",".join(str(k) for k in finding.duplicate_keys[:10])
            kind = "精确" if finding.exact else "估算"
            lines.append(
                "  [重复行] %s <-> %s @parent=%s | 重叠=%s | 重复行数=%d(%s)%s" % (
                    finding.partition_a, finding.partition_b, finding.parent_id,
                    finding.overlap_label, finding.duplicate_row_count, kind,
                    (" | keys=[" + keys + "]") if keys else "",
                )
            )
        for missing in slice_view.missing:
            keys = ",".join(str(k) for k in missing.missing_keys[:10])
            lines.append(
                "  [缺失分区] %s @parent=%s | %s | 估算缺失行=%d%s" % (
                    missing.kind, missing.parent_id, missing.label,
                    missing.estimated_rows,
                    (" | keys=[" + keys + "]") if keys else "",
                )
            )
        for incomplete in slice_view.incomplete:
            lines.append(
                "  [部分切换] %s(%s) source=%s 缺 constraint=%s fk=%s index=%s" % (
                    incomplete.partition_id, incomplete.state, incomplete.source,
                    incomplete.missing_constraints or "-",
                    incomplete.missing_fk or "-",
                    incomplete.missing_indexes or "-",
                )
            )
        lines.append("")

    lines.append("-" * 78)
    lines.append("二、查询旧快照视图")
    lines.append("-" * 78)
    if not result.queries:
        lines.append("(场景中没有 QUERY_RUN 事件)")
    for query in result.queries:
        lines.append(
            "查询 %s (tx=%s) 运行于 t=%d，快照 t=%d" % (
                query.query_id, query.tx_id, query.run_tick, query.snapshot_tick
            )
        )
        for parent_id, views in query.visible.items():
            lines.append("  快照可查询 parent=%s -> [%s]" % (
                parent_id, ", ".join(view.partition_id for view in views) or "空",
            ))
        for parent_id, delta in query.drift.items():
            lines.append(
                "  [快照漂移] parent=%s 旧快照仍见=%s 当前新增=%s" % (
                    parent_id, delta["stale_visible"] or "-",
                    delta["stale_missing"] or "-",
                )
            )
        for finding in query.duplicates:
            lines.append(
                "  [快照重复] %s <-> %s 重复行数=%d" % (
                    finding.partition_a, finding.partition_b,
                    finding.duplicate_row_count,
                )
            )
    lines.append("")

    lines.append("-" * 78)
    lines.append("三、事故与回滚顺序")
    lines.append("-" * 78)
    if not result.incidents:
        lines.append("(未发现约束失败/中止/未完成 DDL 事故)")
    for incident in result.incidents:
        lines.append(
            "事故 %s t=%d kind=%s partition=%s tx=%s" % (
                incident.id, incident.tick, incident.kind,
                incident.partition_id or "-", incident.tx_id or "-",
            )
        )
        if incident.message:
            lines.append("  说明: %s" % incident.message)

    plan = result.recovery_plan
    for incident_plan in plan.incident_plans:
        lines.append("")
        lines.append(
            "回滚计划 %s (%s, partition=%s, tx=%s) — 执行顺序:" % (
                incident_plan.incident_id, incident_plan.kind,
                incident_plan.partition_id or "-", incident_plan.tx_id or "-",
            )
        )
        for step in incident_plan.rollback_steps:
            lines.append(
                "  %2d. [%s] %s :: %s" % (
                    step.order, step.phase, step.action, step.title,
                )
            )
            if step.reason:
                lines.append("       原因: %s" % step.reason)
    if plan.resolution_steps:
        lines.append("")
        lines.append("全局收敛/恢复顺序:")
        for step in plan.resolution_steps:
            lines.append("  R%02d. [%s] %s" % (step.order, step.action, step.title))
            if step.reason:
                lines.append("       建议: %s" % step.reason)
    lines.append("")
    lines.append("=" * 78)
    lines.append("报告结束。本工具为离线推演，不连接任何数据库。")
    lines.append("=" * 78)
    return "\n".join(lines)


def _tick_list(ticks: List[int]) -> str:
    if not ticks:
        return "无"
    return ",".join(str(tick) for tick in ticks)


def render_json(result: EngineResult) -> str:
    return json.dumps(result.to_dict(), ensure_ascii=False, indent=2, default=str)
