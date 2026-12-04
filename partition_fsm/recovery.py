"""Recovery planner: turns failed/partial DDL into ordered rollback steps.

Rollback follows the reverse of the staged attach dependency chain::

    forward:  constraint validated -> foreign keys switched -> indexes switched
    rollback: abort tx -> release locks -> revert indexes (reverse order)
              -> revert foreign keys (reverse order) -> drop constraints
              -> remove parent membership -> verify coverage

The planner also emits global convergence steps for the concurrency window
described in the task: a lock held by an old snapshot transaction blocks
detach, overlapping bounds produce duplicate rows, and constraint failure
after an early detach produces a coverage gap.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .model import Incident, Scenario
from .state_machine import PartitionFSM


@dataclass
class RecoveryStep:
    id: str
    order: int
    phase: str  # rollback | resolution | verification
    action: str
    title: str
    target: str = ""
    tx: Optional[str] = None
    reason: str = ""
    depends_on: List[str] = field(default_factory=list)
    detail: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "order": self.order,
            "phase": self.phase,
            "action": self.action,
            "title": self.title,
            "target": self.target,
            "tx": self.tx,
            "reason": self.reason,
            "depends_on": list(self.depends_on),
            "detail": self.detail,
        }


@dataclass
class IncidentPlan:
    incident_id: str
    kind: str
    partition_id: Optional[str]
    tx_id: Optional[str]
    rollback_steps: List[RecoveryStep] = field(default_factory=list)

    @property
    def rollback_order(self) -> List[str]:
        return [step.id for step in self.rollback_steps]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "kind": self.kind,
            "partition_id": self.partition_id,
            "tx_id": self.tx_id,
            "rollback_order": self.rollback_order,
            "rollback_steps": [step.to_dict() for step in self.rollback_steps],
        }


@dataclass
class RecoveryPlan:
    incident_plans: List[IncidentPlan] = field(default_factory=list)
    resolution_steps: List[RecoveryStep] = field(default_factory=list)

    @property
    def rollback_order(self) -> List[str]:
        order: List[str] = []
        for plan in self.incident_plans:
            order.extend(plan.rollback_order)
        return order

    def to_dict(self) -> Dict[str, Any]:
        return {
            "rollback_order": self.rollback_order,
            "incident_plans": [plan.to_dict() for plan in self.incident_plans],
            "resolution_steps": [step.to_dict() for step in self.resolution_steps],
        }


class _StepBuilder:
    def __init__(self, incident_id: str) -> None:
        self.incident_id = incident_id
        self.steps: List[RecoveryStep] = []
        self._n = 0

    def add(self, phase: str, action: str, title: str, target: str = "",
            tx: Optional[str] = None, reason: str = "",
            detail: Optional[Dict[str, Any]] = None,
            depends_on: Optional[List[str]] = None) -> RecoveryStep:
        self._n += 1
        step_id = "%s-rb%02d" % (self.incident_id, self._n)
        previous = self.steps[-1].id if self.steps else None
        deps = list(depends_on) if depends_on is not None else ([previous] if previous else [])
        step = RecoveryStep(
            id=step_id,
            order=self._n,
            phase=phase,
            action=action,
            title=title,
            target=target,
            tx=tx,
            reason=reason,
            depends_on=deps,
            detail=detail or {},
        )
        self.steps.append(step)
        return step


def _constraint_ids_for_partition(scenario: Scenario, pid: str,
                                  fsm: Optional[PartitionFSM],
    incident: Incident) -> List[str]:
    ids: List[str] = []
    if fsm is not None:
        for cid in fsm.validated_constraint_order:
            spec = scenario.constraints.get(cid)
            if spec is None or spec.kind != "foreign_key":
                ids.append(cid)
    if incident.constraint_id and incident.constraint_id not in ids:
        spec = scenario.constraints.get(incident.constraint_id)
        if spec is None or spec.kind != "foreign_key":
            ids.append(incident.constraint_id)
    for cid, spec in scenario.constraints.items():
        if spec.target == pid and spec.kind != "foreign_key" and cid not in ids:
            ids.append(cid)
    return ids


def _build_attach_rollback(scenario: Scenario, incident: Incident,
                           fsm: Optional[PartitionFSM],
                           tx_status: Dict[str, str]) -> IncidentPlan:
    builder = _StepBuilder(incident.id)
    tx_id = incident.tx_id
    pid = incident.partition_id or ""
    parent_id = scenario.partitions[pid].parent if pid in scenario.partitions else None
    if fsm is not None and fsm.parent_id:
        parent_id = fsm.parent_id
    tx_state = tx_status.get(tx_id or "", "")

    if tx_id and tx_state not in ("committed", "aborted"):
        builder.add(
            "rollback", "abort_ddl_transaction",
            "中止 DDL 事务 %s，停止继续切换" % tx_id,
            target=tx_id, tx=tx_id,
            reason="约束/切换失败后事务仍处于活动状态，必须先中止以阻断后续步骤",
        )

    if tx_id:
        builder.add(
            "rollback", "release_locks",
            "释放事务 %s 在分区 %s / 父表 %s 上的锁" % (tx_id, pid, parent_id or "?"),
            target=tx_id, tx=tx_id,
            reason="回滚补偿期间需要让被阻塞的 detach/查询事务获得锁",
            detail={"partition": pid, "parent": parent_id},
        )

    if fsm is not None:
        for index_id in reversed(list(fsm.switched_index_order)):
            index_spec = scenario.indexes.get(index_id)
            parent_index = index_spec.parent_index if index_spec else None
            builder.add(
                "rollback", "revert_index_switch",
                "反向切换索引 %s：从父索引 %s 摘除" % (index_id, parent_index or "?"),
                target=index_id, tx=tx_id,
                reason="索引切换晚于约束/外键，回滚时必须先按切换逆序撤销",
                detail={"parent_index": parent_index, "partition": pid},
            )

        for fk_id in reversed(list(fsm.switched_fk_order)):
            fk_spec = scenario.constraints.get(fk_id)
            referenced = fk_spec.referenced if fk_spec else None
            builder.add(
                "rollback", "revert_fk_switch",
                "反向切换外键 %s（引用 %s）" % (fk_id, referenced or "?"),
                target=fk_id, tx=tx_id,
                reason="外键切换依赖约束校验通过，需先于约束删除撤销",
                detail={"referenced": referenced, "partition": pid},
            )

    for constraint_id in _constraint_ids_for_partition(scenario, pid, fsm, incident):
        constraint_spec = scenario.constraints.get(constraint_id)
        kind = constraint_spec.kind if constraint_spec else "unknown"
        builder.add(
            "rollback", "drop_attach_constraint",
            "删除/失效 attach 新增约束 %s（kind=%s）" % (constraint_id, kind),
            target=constraint_id, tx=tx_id,
            reason="分区边界/检查约束是路由门控；回滚 attach 时必须移除",
            detail={"kind": kind, "partition": pid},
        )

    builder.add(
        "rollback", "remove_partition_membership",
        "将分区 %s 从父表 %s 的路由集合移除并恢复为独立表" % (pid, parent_id or "?"),
        target=pid, tx=tx_id,
        reason="attach 未提交或失败后，父表不得继续路由到该分区",
        detail={"parent": parent_id},
    )

    builder.add(
        "verification", "verify_coverage",
        "校验父表 %s 的分区边界无重叠、无缺口" % (parent_id or "?"),
        target=parent_id or pid,
        reason="回滚完成后必须确认可查询集合恢复一致",
        detail={"partition": pid},
    )

    return IncidentPlan(
        incident_id=incident.id,
        kind=incident.kind,
        partition_id=incident.partition_id,
        tx_id=incident.tx_id,
        rollback_steps=builder.steps,
    )


def _build_detach_rollback(scenario: Scenario, incident: Incident,
                           tx_status: Dict[str, str]) -> IncidentPlan:
    builder = _StepBuilder(incident.id)
    tx_id = incident.tx_id
    pid = incident.partition_id or ""
    parent_id = scenario.partitions[pid].parent if pid in scenario.partitions else None
    tx_state = tx_status.get(tx_id or "", "")

    if tx_id and tx_state not in ("committed", "aborted"):
        builder.add(
            "rollback", "abort_ddl_transaction",
            "中止 detach 事务 %s" % tx_id,
            target=tx_id, tx=tx_id,
            reason="detach 失败时事务需要回滚",
        )
    if tx_id:
        builder.add(
            "rollback", "release_locks",
            "释放 detach 事务 %s 持有的锁" % tx_id,
            target=tx_id, tx=tx_id,
        )
    builder.add(
        "rollback", "restore_partition_membership",
        "恢复分区 %s 到父表 %s（detach 未提交，目录成员关系保持不变）" % (pid, parent_id or "?"),
        target=pid, tx=tx_id,
        reason="detach 仅在提交时移除成员；中止后应继续可查询",
        detail={"parent": parent_id},
    )
    builder.add(
        "verification", "verify_coverage",
        "校验父表 %s 分区集合与边界" % (parent_id or "?"),
        target=parent_id or pid,
    )
    return IncidentPlan(
        incident_id=incident.id,
        kind=incident.kind,
        partition_id=incident.partition_id,
        tx_id=incident.tx_id,
        rollback_steps=builder.steps,
    )


def build_recovery_plan(
    scenario: Scenario,
    fsms: Dict[str, PartitionFSM],
    incidents: List[Incident],
    slices: List[Any],
    lock_manager: Any,
    tx_status: Optional[Dict[str, str]] = None,
) -> RecoveryPlan:
    """Build ordered rollback plans plus global convergence steps."""
    tx_status = tx_status or {}
    plan = RecoveryPlan()

    for incident in sorted(incidents, key=lambda item: (item.tick, item.id)):
        fsm = fsms.get(incident.partition_id or "") if incident.partition_id else None
        if incident.kind in ("detach_aborted", "detach_in_progress"):
            plan.incident_plans.append(_build_detach_rollback(scenario, incident, tx_status))
        elif incident.kind == "lock_wait_unresolved":
            # Lock waits are resolved by the global resolution sequence below.
            continue
        else:
            plan.incident_plans.append(
                _build_attach_rollback(scenario, incident, fsm, tx_status)
            )

    builder = _StepBuilder("global")
    final_slice = slices[-1] if slices else None

    waits = list(getattr(lock_manager, "waits", []))
    for wait in sorted(waits, key=lambda item: (item.requested_at, item.wait_id)):
        blockers = lock_manager.blockers_for(
            final_slice.tick if final_slice else wait.requested_at,
            wait.tx, wait.relation, wait.mode,
        )
        blocker_desc = ", ".join(
            "%s(%s,%s)" % (lock.holder, lock.mode.value, lock.id) for lock in blockers
        ) or "unknown holder"
        builder.add(
            "resolution", "resolve_lock_wait",
            "处理锁等待：事务 %s 请求 %s 上的 %s，被 %s 阻塞"
            % (wait.tx, wait.relation, wait.mode.value, blocker_desc),
            target=wait.relation, tx=wait.tx,
            reason="旧快照/长查询事务仍持有旧分区锁，detach/attach 无法完成",
            detail={
                "wait_id": wait.wait_id,
                "blockers": [
                    {"lock_id": lock.id, "holder": lock.holder, "mode": lock.mode.value}
                    for lock in blockers
                ],
            },
        )
        builder.add(
            "resolution", "wait_or_terminate_blocker",
            "等待阻塞事务 %s 结束，或在确认安全后终止它以释放锁"
            % ", ".join(sorted({lock.holder for lock in blockers}) or [wait.tx]),
            target=wait.relation,
            reason="锁释放后等待队列会按 FIFO 自动授权 DDL 请求",
        )

    if final_slice is not None:
        for finding in getattr(final_slice, "duplicates", []):
            state_a = fsms.get(finding.partition_a)
            state_b = fsms.get(finding.partition_b)
            attach_side = None
            for pid, fsm in ((finding.partition_a, state_a), (finding.partition_b, state_b)):
                if fsm is not None and fsm.state in (
                    "attach_failed", "attach_wait_lock", "attach_running",
                    "attach_constraint_validated", "attach_fk_switched",
                    "attach_index_switched",
                ):
                    attach_side = pid
                    break
            if attach_side:
                recommendation = (
                    "优先回滚尚未完成的 attach 分区 %s（使用对应 incident 的回滚顺序），"
                    "或先完成外键/索引切换并提交 attach，再 detach 旧分区" % attach_side
                )
            else:
                recommendation = (
                    "确认新分区约束/外键/索引全部就绪后，按顺序 detach 旧分区 %s，"
                    "消除重叠路由" % finding.partition_a
                )
            builder.add(
                "resolution", "resolve_overlap",
                "消除重复路由：%s ↔ %s 重叠，重复键 %d 个（%s）"
                % (finding.partition_a, finding.partition_b,
                   finding.duplicate_row_count, finding.overlap_label),
                target=finding.parent_id,
                reason=recommendation,
                detail={
                    "pair": [finding.partition_a, finding.partition_b],
                    "duplicate_row_count": finding.duplicate_row_count,
                    "exact": finding.exact,
                    "tick": finding.tick,
                },
            )

        for missing in getattr(final_slice, "missing", []):
            builder.add(
                "resolution", "restore_coverage",
                "恢复缺失覆盖：父表 %s 的 %s（约 %d 行）"
                % (missing.parent_id, missing.label, missing.estimated_rows),
                target=missing.partition_id or missing.parent_id,
                reason="先回滚失败的 attach，修复约束数据后重试；或重新 attach 被过早 detach 的旧分区",
                detail=missing.to_dict(),
            )

    builder.add(
        "verification", "verify_final_topology",
        "最终校验：每个父表分区边界互斥且覆盖预期键域，查询快照与提交拓扑一致",
        target="*",
        reason="所有补偿/收敛步骤完成后输出最终可查询集合与异常计数",
    )
    plan.resolution_steps = builder.steps
    return plan
