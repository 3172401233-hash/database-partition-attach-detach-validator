"""Deterministic event replay engine.

The engine replays a :class:`~partition_fsm.model.Scenario` tick by tick and
produces one :class:`SliceView` per time slice.  It owns the lock manager,
the per-partition state machines, the committed topology history and the
query-snapshot evaluations.

Visibility rules (see README for the full contract):

* ``mvcc`` mode: a fresh query sees only partitions whose DDL transaction has
  committed at or before the slice;
* ``phase_gated`` mode (default): in addition to committed partitions, an
  attach in progress is routable as soon as its bound/constraint gate is
  validated; foreign-key/index switch completeness is reported as readiness
  flags.  Detach only removes membership at commit, and a lock-blocked detach
  simply keeps the old partition visible.
* Queries carry their own ``snapshot`` tick and are evaluated against the
  committed topology history of that tick (old snapshot behavior).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

from .analysis import (
    DuplicateFinding,
    MissingFinding,
    drift,
    find_duplicates,
    find_missing,
)
from .locks import Grant, LockManager, LockMode
from .model import (
    EVENT_ATTACH_BEGIN,
    EVENT_CONSTRAINT_FAILED,
    EVENT_CONSTRAINT_VALIDATED,
    EVENT_DETACH_BEGIN,
    EVENT_FK_FAILED,
    EVENT_FK_SWITCHED,
    EVENT_INDEX_FAILED,
    EVENT_INDEX_SWITCHED,
    EVENT_LOCK_ACQUIRE,
    EVENT_LOCK_RELEASE,
    EVENT_QUERY_RUN,
    EVENT_TX_ABORT,
    EVENT_TX_BEGIN,
    EVENT_TX_COMMIT,
    AttachState,
    Incident,
    Scenario,
    TxState,
    VisibilityMode,
    VisiblePartition,
)
from .recovery import RecoveryPlan, build_recovery_plan
from .state_machine import PartitionFSM


def vp_to_dict(view: VisiblePartition) -> Dict[str, Any]:
    return {
        "partition_id": view.partition_id,
        "parent_id": view.parent_id,
        "bound": view.bound.to_dict() if view.bound is not None else None,
        "state": view.state,
        "source": view.source,
        "constraint_validated": view.constraint_validated,
        "fk_switched": view.fk_switched,
        "indexes_switched": list(view.indexes_switched),
        "indexes_pending": list(view.indexes_pending),
        "ready": view.ready,
        "row_count": view.row_count,
        "keys": list(view.keys),
    }


@dataclass
class IncompletePartition:
    tick: int
    parent_id: str
    partition_id: str
    state: str
    source: str
    missing_constraints: List[str]
    missing_fk: List[str]
    missing_indexes: List[str]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tick": self.tick,
            "parent_id": self.parent_id,
            "partition_id": self.partition_id,
            "state": self.state,
            "source": self.source,
            "missing_constraints": self.missing_constraints,
            "missing_fk": self.missing_fk,
            "missing_indexes": self.missing_indexes,
        }


@dataclass
class SliceView:
    tick: int
    queryable: Dict[str, List[VisiblePartition]]
    committed_queryable: Dict[str, List[VisiblePartition]]
    committed: Dict[str, List[str]]
    locks: List[Dict[str, Any]]
    lock_waits: List[Dict[str, Any]]
    transactions: Dict[str, str]
    events: List[Dict[str, Any]]
    duplicates: List[DuplicateFinding] = field(default_factory=list)
    missing: List[MissingFinding] = field(default_factory=list)
    incomplete: List[IncompletePartition] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tick": self.tick,
            "queryable": {
                parent: [vp_to_dict(vp) for vp in views]
                for parent, views in self.queryable.items()
            },
            "committed_queryable": {
                parent: [vp_to_dict(vp) for vp in views]
                for parent, views in self.committed_queryable.items()
            },
            "committed": {parent: list(ids) for parent, ids in self.committed.items()},
            "locks": list(self.locks),
            "lock_waits": list(self.lock_waits),
            "transactions": dict(self.transactions),
            "events": list(self.events),
            "duplicates": [item.to_dict() for item in self.duplicates],
            "missing": [item.to_dict() for item in self.missing],
            "incomplete": [item.to_dict() for item in self.incomplete],
        }


@dataclass
class QueryView:
    query_id: str
    tx_id: str
    run_tick: int
    snapshot_tick: int
    visible: Dict[str, List[VisiblePartition]]
    duplicates: List[DuplicateFinding]
    drift: Dict[str, Dict[str, List[str]]]
    current_committed: Dict[str, List[str]]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "query_id": self.query_id,
            "tx_id": self.tx_id,
            "run_tick": self.run_tick,
            "snapshot_tick": self.snapshot_tick,
            "visible": {
                parent: [vp_to_dict(vp) for vp in views]
                for parent, views in self.visible.items()
            },
            "duplicates": [item.to_dict() for item in self.duplicates],
            "drift": dict(self.drift),
            "current_committed": {
                parent: list(ids) for parent, ids in self.current_committed.items()
            },
        }


@dataclass
class EngineResult:
    scenario: Scenario
    visibility_mode: str
    max_tick: int
    slices: List[SliceView]
    queries: List[QueryView]
    incidents: List[Incident]
    recovery_plan: RecoveryPlan
    errors: List[str] = field(default_factory=list)

    def summary(self) -> Dict[str, Any]:
        duplicate_ticks = sorted({
            slice_view.tick for slice_view in self.slices if slice_view.duplicates
        })
        missing_ticks = sorted({
            slice_view.tick for slice_view in self.slices if slice_view.missing
        })
        incomplete_ticks = sorted({
            slice_view.tick for slice_view in self.slices if slice_view.incomplete
        })
        incident_counts: Dict[str, int] = {}
        for incident in self.incidents:
            incident_counts[incident.kind] = incident_counts.get(incident.kind, 0) + 1
        final_waits = self.slices[-1].lock_waits if self.slices else []
        return {
            "scenario": self.scenario.name,
            "visibility_mode": self.visibility_mode,
            "ticks": list(range(0, self.max_tick + 1)),
            "slice_count": len(self.slices),
            "duplicate_ticks": duplicate_ticks,
            "duplicate_finding_count": sum(len(s.duplicates) for s in self.slices),
            "missing_ticks": missing_ticks,
            "missing_finding_count": sum(len(s.missing) for s in self.slices),
            "incomplete_ticks": incomplete_ticks,
            "query_count": len(self.queries),
            "incident_counts": incident_counts,
            "final_lock_wait_count": len(final_waits),
            "rollback_step_count": len(self.recovery_plan.rollback_order),
            "resolution_step_count": len(self.recovery_plan.resolution_steps),
            "error_count": len(self.errors),
        }

    def to_dict(self) -> Dict[str, Any]:
        return {
            "summary": self.summary(),
            "slices": [slice_view.to_dict() for slice_view in self.slices],
            "queries": [query.to_dict() for query in self.queries],
            "incidents": [
                {
                    "id": incident.id,
                    "kind": incident.kind,
                    "tick": incident.tick,
                    "partition_id": incident.partition_id,
                    "tx_id": incident.tx_id,
                    "constraint_id": incident.constraint_id,
                    "index_id": incident.index_id,
                    "message": incident.message,
                    "details": incident.details,
                }
                for incident in self.incidents
            ],
            "recovery_plan": self.recovery_plan.to_dict(),
            "errors": list(self.errors),
        }


class Engine:
    """Replays a :class:`Scenario` and builds an :class:`EngineResult`."""

    def __init__(self, scenario: Scenario) -> None:
        self.scenario = scenario
        self.visibility_mode = scenario.visibility_mode
        self.lock_manager = LockManager()
        for lock_spec in scenario.locks:
            self.lock_manager.seed_declared(lock_spec)

        self.fsms: Dict[str, PartitionFSM] = {}
        for partition_id, partition_spec in scenario.partitions.items():
            fsm = PartitionFSM(partition_spec)
            self._seed_switch_status(fsm, partition_id)
            self.fsms[partition_id] = fsm

        self.tx_status: Dict[str, str] = {
            tx_id: TxState.DECLARED.value for tx_id in scenario.transactions
        }

        self.committed: Dict[str, List[str]] = {
            table_id: [] for table_id in scenario.tables
        }
        for partition in scenario.partitions.values():
            if partition.parent:
                self.committed.setdefault(partition.parent, [])
        for partition in scenario.partitions.values():
            fsm = self.fsms[partition.id]
            if partition.parent and fsm.state == AttachState.ATTACHED.value:
                members = self.committed.setdefault(partition.parent, [])
                if partition.id not in members:
                    members.append(partition.id)

        self.history: Dict[int, Dict[str, List[str]]] = {}
        self.slices: List[SliceView] = []
        self.queries: List[QueryView] = []
        self.incidents: List[Incident] = []
        self.errors: List[str] = []

        self.tx_ddl: Dict[str, Dict[str, str]] = {}
        self._wait_context: Dict[str, Dict[str, str]] = {}
        self._ddl_waits: Dict[str, Set[str]] = {}
        self._incident_keys: Set[str] = set()
        self._incident_seq = 0

    # ------------------------------------------------------------- setup utils
    def _seed_switch_status(self, fsm: PartitionFSM, partition_id: str) -> None:
        for constraint in self.scenario.constraints.values():
            if constraint.target != partition_id:
                continue
            if constraint.kind == "foreign_key":
                fsm.fk_status[constraint.id] = "switched" if constraint.validated else "pending"
            else:
                fsm.constraint_status[constraint.id] = (
                    "validated" if constraint.validated else "pending"
                )
        for index in self.scenario.indexes.values():
            if index.table == partition_id and index.parent_index:
                fsm.index_status[index.id] = "switched" if index.switched else "pending"

    def _add_incident(self, kind: str, tick: int, partition_id: Optional[str],
                      tx_id: Optional[str], message: str,
                      constraint_id: Optional[str] = None,
                      index_id: Optional[str] = None,
                      details: Optional[Dict[str, Any]] = None) -> Optional[Incident]:
        key = "%s|%s|%s|%s" % (kind, partition_id, constraint_id, index_id)
        if key in self._incident_keys:
            return None
        self._incident_keys.add(key)
        self._incident_seq += 1
        incident = Incident(
            id="inc-%02d" % self._incident_seq,
            kind=kind,
            tick=tick,
            partition_id=partition_id,
            tx_id=tx_id,
            constraint_id=constraint_id,
            index_id=index_id,
            message=message,
            details=details or {},
        )
        self.incidents.append(incident)
        return incident

    def _tx_for_partition(self, partition_id: str) -> Optional[str]:
        for tx_id, ddl in self.tx_ddl.items():
            if ddl.get("partition") == partition_id:
                return tx_id
        return None

    def _activate_due_transactions(self, tick: int) -> None:
        for tx_id, tx_spec in self.scenario.transactions.items():
            if self.tx_status.get(tx_id) == TxState.DECLARED.value and tx_spec.start <= tick:
                self.tx_status[tx_id] = TxState.ACTIVE.value

    # ------------------------------------------------------------------- run
    def run(self) -> EngineResult:
        max_tick = self.scenario.max_tick()
        for tick in range(0, max_tick + 1):
            self._run_tick(tick)
        self._finalize_incidents(max_tick)
        recovery_plan = build_recovery_plan(
            scenario=self.scenario,
            fsms=self.fsms,
            incidents=self.incidents,
            slices=self.slices,
            lock_manager=self.lock_manager,
            tx_status=self.tx_status,
        )
        return EngineResult(
            scenario=self.scenario,
            visibility_mode=self.visibility_mode,
            max_tick=max_tick,
            slices=self.slices,
            queries=self.queries,
            incidents=self.incidents,
            recovery_plan=recovery_plan,
            errors=self.errors,
        )

    def _run_tick(self, tick: int) -> None:
        records: List[Dict[str, Any]] = []
        self._activate_due_transactions(tick)
        for grant in self.lock_manager.pump(tick):
            self._handle_grant(grant, tick, records)

        for event in self.scenario.events:
            if event.time != tick:
                continue
            try:
                self._dispatch(event.type, event.payload, tick, records)
            except Exception as exc:  # keep replaying the rest of the trace
                self.errors.append("t=%d %s: %s" % (tick, event.type, exc))
                records.append({"type": event.type, "error": str(exc), "payload": event.payload})

        for grant in self.lock_manager.pump(tick):
            self._handle_grant(grant, tick, records)
        self._activate_due_transactions(tick)

        slice_view = self._build_slice(tick, records)
        self.slices.append(slice_view)
        self.history[tick] = {
            parent: list(ids) for parent, ids in self.committed.items()
        }

    def _handle_grant(self, grant: Grant, tick: int, records: List[Dict[str, Any]]) -> None:
        records.append({
            "type": "LOCK_GRANTED",
            "wait_id": grant.wait_id,
            "lock_id": grant.lock.id,
            "relation": grant.lock.relation,
            "mode": grant.lock.mode.value,
            "holder": grant.lock.holder,
            "tick": tick,
        })
        if not grant.wait_id:
            return
        context = self._wait_context.pop(grant.wait_id, None)
        if not context:
            return
        partition_id = context["partition"]
        outstanding = self._ddl_waits.get(partition_id, set())
        outstanding.discard(grant.wait_id)
        if not outstanding:
            self.fsms[partition_id].locks_granted(tick)

    # -------------------------------------------------------------- dispatch
    def _dispatch(self, event_type: str, payload: Dict[str, Any],
                  tick: int, records: List[Dict[str, Any]]) -> None:
        records.append({"type": event_type, "tick": tick, "payload": dict(payload)})

        if event_type == EVENT_TX_BEGIN:
            tx_id = payload["tx"]
            if tx_id not in self.scenario.transactions:
                from .model import TxSpec
                self.scenario.transactions[tx_id] = TxSpec(id=tx_id, start=tick)
                self.tx_status[tx_id] = TxState.ACTIVE.value
            else:
                self.tx_status[tx_id] = TxState.ACTIVE.value
            return

        if event_type == EVENT_TX_COMMIT:
            tx_id = payload["tx"]
            self.tx_status[tx_id] = TxState.COMMITTED.value
            self.lock_manager.release_all_for_holder(tx_id)
            ddl = self.tx_ddl.get(tx_id)
            if ddl:
                partition_id = ddl["partition"]
                fsm = self.fsms[partition_id]
                if ddl["kind"] == "ddl_attach":
                    fsm.commit_attach(tick)
                    parent_id = fsm.parent_id
                    members = self.committed.setdefault(parent_id, [])
                    if partition_id not in members:
                        members.append(partition_id)
                elif ddl["kind"] == "ddl_detach":
                    fsm.commit_detach(tick)
                    parent_id = fsm.parent_id
                    members = self.committed.setdefault(parent_id, [])
                    if partition_id in members:
                        members.remove(partition_id)
            return

        if event_type == EVENT_TX_ABORT:
            tx_id = payload["tx"]
            reason = payload.get("reason", "transaction aborted")
            self.tx_status[tx_id] = TxState.ABORTED.value
            self.lock_manager.release_all_for_holder(tx_id)
            ddl = self.tx_ddl.get(tx_id)
            if ddl:
                partition_id = ddl["partition"]
                fsm = self.fsms[partition_id]
                if ddl["kind"] == "ddl_attach":
                    had_failure = fsm.failure is not None
                    fsm.abort_attach(tick, reason)
                    if not had_failure:
                        self._add_incident(
                            "tx_aborted", tick, partition_id, tx_id,
                            "attach 事务 %s 在部分切换后中止：%s" % (tx_id, reason),
                            details={"reason": reason,
                                     "switch_summary": fsm.switch_summary()},
                        )
                elif ddl["kind"] == "ddl_detach":
                    fsm.abort_detach(tick, reason)
                    self._add_incident(
                        "detach_aborted", tick, partition_id, tx_id,
                        "detach 事务 %s 中止并回滚成员关系：%s" % (tx_id, reason),
                        details={"reason": reason},
                    )
            return

        if event_type == EVENT_LOCK_ACQUIRE:
            if payload.get("lock") and payload["lock"] in {spec.id for spec in self.scenario.locks}:
                return
            holder = payload.get("holder") or payload.get("tx") or "unknown"
            mode = LockMode(payload.get("mode", LockMode.ACCESS_SHARE.value))
            result = self.lock_manager.request(
                tick, holder, payload["relation"], mode,
                purpose=payload.get("purpose", "manual"),
                lock_id=payload.get("id"),
            )
            if not result.granted and result.wait is not None:
                records.append({
                    "type": "LOCK_WAIT",
                    "wait_id": result.wait.wait_id,
                    "blockers": [lock.id for lock in result.blockers],
                })
            return

        if event_type == EVENT_LOCK_RELEASE:
            self.lock_manager.release(
                lock_id=payload.get("lock"),
                relation=payload.get("relation"),
                holder=payload.get("holder") or payload.get("tx"),
            )
            return

        if event_type == EVENT_ATTACH_BEGIN:
            tx_id = payload["tx"]
            partition_id = payload["partition"]
            parent_id = payload.get("parent") or self.scenario.partitions[partition_id].parent
            fsm = self.fsms[partition_id]
            fsm.attach_begin(tick, tx_id, parent_id)
            self.tx_ddl[tx_id] = {"partition": partition_id, "kind": "ddl_attach"}
            self.tx_status[tx_id] = TxState.ACTIVE.value
            self._request_ddl_locks(tick, tx_id, partition_id, parent_id, fsm)
            return

        if event_type == EVENT_DETACH_BEGIN:
            tx_id = payload["tx"]
            partition_id = payload["partition"]
            parent_id = self.scenario.partitions[partition_id].parent
            fsm = self.fsms[partition_id]
            fsm.detach_begin(tick, tx_id)
            self.tx_ddl[tx_id] = {"partition": partition_id, "kind": "ddl_detach"}
            self.tx_status[tx_id] = TxState.ACTIVE.value
            self._request_ddl_locks(tick, tx_id, partition_id, parent_id, fsm)
            return

        if event_type == EVENT_CONSTRAINT_VALIDATED:
            constraint_id = payload["constraint"]
            constraint = self.scenario.constraints.get(constraint_id)
            partition_id = payload.get("partition") or (constraint.target if constraint else "")
            fsm = self.fsms[partition_id]
            fsm.record_constraint(constraint_id, "validated")
            fsm.constraint_validated(tick, constraint_id)
            return

        if event_type == EVENT_CONSTRAINT_FAILED:
            constraint_id = payload["constraint"]
            reason = payload.get("reason", "constraint validation failed")
            constraint = self.scenario.constraints.get(constraint_id)
            partition_id = payload.get("partition") or (constraint.target if constraint else "")
            fsm = self.fsms[partition_id]
            fsm.record_constraint(constraint_id, "failed")
            fsm.constraint_failed(tick, constraint_id, reason)
            tx_id = self._tx_for_partition(partition_id)
            self._add_incident(
                "constraint_failed", tick, partition_id, tx_id,
                "约束 %s 校验失败：%s" % (constraint_id, reason),
                constraint_id=constraint_id,
                details={"reason": reason,
                         "constraint_kind": constraint.kind if constraint else None},
            )
            return

        if event_type == EVENT_FK_SWITCHED:
            constraint_id = payload["constraint"]
            constraint = self.scenario.constraints.get(constraint_id)
            partition_id = payload.get("partition") or (constraint.target if constraint else "")
            fsm = self.fsms[partition_id]
            fsm.record_fk(constraint_id, "switched")
            fsm.fk_switched(tick, constraint_id)
            return

        if event_type == EVENT_FK_FAILED:
            constraint_id = payload["constraint"]
            reason = payload.get("reason", "foreign key switch failed")
            constraint = self.scenario.constraints.get(constraint_id)
            partition_id = payload.get("partition") or (constraint.target if constraint else "")
            fsm = self.fsms[partition_id]
            fsm.record_fk(constraint_id, "failed")
            fsm.fk_failed(tick, constraint_id, reason)
            tx_id = self._tx_for_partition(partition_id)
            self._add_incident(
                "fk_failed", tick, partition_id, tx_id,
                "外键 %s 切换失败：%s" % (constraint_id, reason),
                constraint_id=constraint_id, details={"reason": reason},
            )
            return

        if event_type == EVENT_INDEX_SWITCHED:
            index_id = payload["index"]
            index = self.scenario.indexes.get(index_id)
            partition_id = payload.get("partition") or (index.table if index else "")
            fsm = self.fsms[partition_id]
            fsm.record_index(index_id, "switched")
            fsm.index_switched(tick, index_id)
            return

        if event_type == EVENT_INDEX_FAILED:
            index_id = payload["index"]
            reason = payload.get("reason", "index switch failed")
            index = self.scenario.indexes.get(index_id)
            partition_id = payload.get("partition") or (index.table if index else "")
            fsm = self.fsms[partition_id]
            fsm.record_index(index_id, "failed")
            fsm.index_failed(tick, index_id, reason)
            tx_id = self._tx_for_partition(partition_id)
            self._add_incident(
                "index_failed", tick, partition_id, tx_id,
                "索引 %s 切换失败：%s" % (index_id, reason),
                index_id=index_id, details={"reason": reason},
            )
            return

        if event_type == EVENT_QUERY_RUN:
            tx_id = payload.get("tx") or payload.get("query")
            if not tx_id:
                raise ValueError("QUERY_RUN requires 'tx'")
            tx_spec = self.scenario.transactions.get(tx_id)
            snapshot_tick = payload.get("snapshot")
            if snapshot_tick is None:
                snapshot_tick = tx_spec.snapshot if tx_spec and tx_spec.snapshot is not None else (
                    tx_spec.start if tx_spec else tick
                )
            view = self._build_query_view(tx_id, tick, int(snapshot_tick))
            self.queries.append(view)
            return

        raise ValueError("unknown event type %r" % event_type)

    def _request_ddl_locks(self, tick: int, tx_id: str, partition_id: str,
                           parent_id: Optional[str], fsm: PartitionFSM) -> None:
        wait_ids: Set[str] = set()
        requests = [
            (parent_id, LockMode.SHARE_UPDATE_EXCLUSIVE, "parent"),
            (partition_id, LockMode.ACCESS_EXCLUSIVE, "partition"),
        ]
        for relation, mode, purpose in requests:
            if not relation:
                continue
            result = self.lock_manager.request(tick, tx_id, relation, mode, purpose=purpose)
            if not result.granted and result.wait is not None:
                wait_ids.add(result.wait.wait_id)
                self._wait_context[result.wait.wait_id] = {"partition": partition_id}
        self._ddl_waits[partition_id] = wait_ids
        if not wait_ids:
            fsm.locks_granted(tick)

    # ------------------------------------------------------------- view build
    def _visible_partition(self, partition_id: str, parent_id: str,
                           source: str) -> VisiblePartition:
        spec = self.scenario.partitions[partition_id]
        fsm = self.fsms[partition_id]
        missing_constraints: List[str] = []
        for constraint in self.scenario.constraints.values():
            if constraint.target != partition_id or constraint.kind == "foreign_key":
                continue
            status = fsm.constraint_status.get(
                constraint.id, "validated" if constraint.validated else "pending"
            )
            if status != "validated":
                missing_constraints.append(constraint.id)

        missing_fk: List[str] = []
        for constraint in self.scenario.constraints.values():
            if constraint.target != partition_id or constraint.kind != "foreign_key":
                continue
            status = fsm.fk_status.get(
                constraint.id, "switched" if constraint.validated else "pending"
            )
            if status != "switched":
                missing_fk.append(constraint.id)

        switched_indexes: List[str] = []
        pending_indexes: List[str] = []
        for index in self.scenario.indexes.values():
            if index.table != partition_id or not index.parent_index:
                continue
            status = fsm.index_status.get(
                index.id, "switched" if index.switched else "pending"
            )
            if status == "switched":
                switched_indexes.append(index.id)
            else:
                pending_indexes.append(index.id)

        ready = not missing_constraints and not missing_fk and not pending_indexes
        return VisiblePartition(
            partition_id=partition_id,
            parent_id=parent_id,
            bound=spec.bound,
            state=fsm.state,
            source=source,
            constraint_validated=not missing_constraints,
            fk_switched=not missing_fk,
            indexes_switched=sorted(switched_indexes),
            indexes_pending=sorted(pending_indexes),
            ready=ready,
            row_count=spec.row_count,
            keys=list(spec.keys),
        )

    def _visible_for_parent(self, parent_id: str):
        committed_ids = list(self.committed.get(parent_id, []))
        committed_views = [
            self._visible_partition(pid, parent_id, "committed") for pid in committed_ids
        ]
        if self.visibility_mode == VisibilityMode.MVCC.value:
            return committed_views, committed_views

        live_views = list(committed_views)
        existing = set(committed_ids)
        gated: List[VisiblePartition] = []
        for partition_id, fsm in self.fsms.items():
            spec = self.scenario.partitions[partition_id]
            effective_parent = fsm.parent_id or spec.parent
            if effective_parent != parent_id or partition_id in existing:
                continue
            if fsm.state == AttachState.ATTACH_FAILED.value:
                continue
            if not fsm.phase_gate_open():
                continue
            tx_id = fsm.attach_tx
            if tx_id and self.tx_status.get(tx_id) in (
                TxState.COMMITTED.value, TxState.ABORTED.value
            ):
                continue
            gated.append(self._visible_partition(partition_id, parent_id, "phase_gated"))
        gated.sort(key=lambda view: view.partition_id)
        live_views.extend(gated)
        return live_views, committed_views

    def _build_slice(self, tick: int, records: List[Dict[str, Any]]) -> SliceView:
        parent_ids: List[str] = list(self.scenario.tables.keys())
        for partition in self.scenario.partitions.values():
            if partition.parent and partition.parent not in parent_ids:
                parent_ids.append(partition.parent)
        for fsm in self.fsms.values():
            if fsm.parent_id and fsm.parent_id not in parent_ids:
                parent_ids.append(fsm.parent_id)

        queryable: Dict[str, List[VisiblePartition]] = {}
        committed_queryable: Dict[str, List[VisiblePartition]] = {}
        duplicates: List[DuplicateFinding] = []
        missing: List[MissingFinding] = []
        incomplete: List[IncompletePartition] = []

        for parent_id in dict.fromkeys(parent_ids):
            live_views, committed_views = self._visible_for_parent(parent_id)
            queryable[parent_id] = live_views
            committed_queryable[parent_id] = committed_views
            table = self.scenario.tables.get(parent_id)
            duplicates.extend(
                find_duplicates(tick, parent_id, live_views, self.scenario.partitions)
            )
            if table is not None:
                missing.extend(
                    find_missing(tick, table, live_views, self.scenario.partitions)
                )
            for view in live_views:
                if view.ready:
                    continue
                incomplete.append(
                    IncompletePartition(
                        tick=tick,
                        parent_id=parent_id,
                        partition_id=view.partition_id,
                        state=view.state,
                        source=view.source,
                        missing_constraints=[] if view.constraint_validated else [
                            cid for cid, c in self.scenario.constraints.items()
                            if c.target == view.partition_id and c.kind != "foreign_key"
                        ],
                        missing_fk=[
                            cid for cid, c in self.scenario.constraints.items()
                            if c.target == view.partition_id and c.kind == "foreign_key"
                            and not view.fk_switched
                        ],
                        missing_indexes=list(view.indexes_pending),
                    )
                )

        transactions = {
            tx_id: self.tx_status.get(tx_id, TxState.DECLARED.value)
            for tx_id in self.scenario.transactions
        }
        return SliceView(
            tick=tick,
            queryable=queryable,
            committed_queryable=committed_queryable,
            committed={parent: list(ids) for parent, ids in self.committed.items()},
            locks=self.lock_manager.lock_views(tick),
            lock_waits=self.lock_manager.wait_views(tick),
            transactions=transactions,
            events=list(records),
            duplicates=duplicates,
            missing=missing,
            incomplete=incomplete,
        )

    def _committed_at(self, snapshot_tick: int) -> Dict[str, List[str]]:
        if snapshot_tick in self.history:
            return self.history[snapshot_tick]
        applicable = [tick for tick in self.history if tick <= snapshot_tick]
        if applicable:
            return self.history[max(applicable)]
        return self.committed

    def _build_query_view(self, tx_id: str, run_tick: int,
                          snapshot_tick: int) -> QueryView:
        snapshot_committed = self._committed_at(snapshot_tick)
        visible: Dict[str, List[VisiblePartition]] = {}
        duplicates: List[DuplicateFinding] = []
        for parent_id, partition_ids in snapshot_committed.items():
            views = [
                self._visible_partition(pid, parent_id, "snapshot") for pid in partition_ids
            ]
            visible[parent_id] = views
            duplicates.extend(
                find_duplicates(
                    run_tick, parent_id, views, self.scenario.partitions,
                    scope="snapshot", query_id=tx_id,
                )
            )
        current_committed = {
            parent: list(ids) for parent, ids in self.committed.items()
        }
        drift_map: Dict[str, Dict[str, List[str]]] = {}
        for parent_id in set(list(snapshot_committed.keys()) + list(current_committed.keys())):
            delta = drift(
                snapshot_committed.get(parent_id, []),
                current_committed.get(parent_id, []),
            )
            if delta["stale_visible"] or delta["stale_missing"]:
                drift_map[parent_id] = delta
        return QueryView(
            query_id=tx_id,
            tx_id=tx_id,
            run_tick=run_tick,
            snapshot_tick=snapshot_tick,
            visible=visible,
            duplicates=duplicates,
            drift=drift_map,
            current_committed=current_committed,
        )

    # ------------------------------------------------------------- finalize
    def _finalize_incidents(self, max_tick: int) -> None:
        for partition_id, fsm in self.fsms.items():
            tx_id = fsm.attach_tx or fsm.detach_tx or self._tx_for_partition(partition_id)
            tx_state = self.tx_status.get(tx_id or "", "") if tx_id else ""

            if fsm.state == AttachState.ATTACH_FAILED.value:
                already = any(
                    incident.partition_id == partition_id
                    and incident.kind in ("constraint_failed", "tx_aborted",
                                          "fk_failed", "index_failed")
                    for incident in self.incidents
                )
                if not already:
                    self._add_incident(
                        "attach_failed", max_tick, partition_id, tx_id,
                        "分区 %s 停留在 attach_failed 状态" % partition_id,
                        details={"switch_summary": fsm.switch_summary()},
                    )
                continue

            if fsm.state in (AttachState.ATTACH_WAIT_LOCK.value,
                             AttachState.DETACH_WAIT_LOCK.value):
                waiting = [w for w in self.lock_manager.waits
                           if w.tx == tx_id or self._wait_context_for_partition(partition_id, w.wait_id)]
                self._add_incident(
                    "lock_wait_unresolved", max_tick, partition_id, tx_id,
                    "分区 %s 的 DDL 在时间片 %d 结束时仍等待锁" % (partition_id, max_tick),
                    details={"waits": [w.wait_id for w in waiting],
                             "state": fsm.state},
                )
                continue

            active_attach_states = (
                AttachState.ATTACH_RUNNING.value,
                AttachState.ATTACH_CONSTRAINT_OK.value,
                AttachState.ATTACH_FK_DONE.value,
                AttachState.ATTACH_INDEX_DONE.value,
            )
            if fsm.state in active_attach_states and tx_state in (
                TxState.ACTIVE.value, TxState.DECLARED.value, ""
            ):
                self._add_incident(
                    "partial_attach", max_tick, partition_id, tx_id,
                    "分区 %s attach 已推进到 %s，但轨迹结束时事务未提交/回滚"
                    % (partition_id, fsm.state),
                    details={"switch_summary": fsm.switch_summary(),
                             "tx_state": tx_state},
                )

            if fsm.state == AttachState.DETACH_RUNNING.value and tx_state in (
                TxState.ACTIVE.value, TxState.DECLARED.value, ""
            ):
                self._add_incident(
                    "detach_in_progress", max_tick, partition_id, tx_id,
                    "分区 %s detach 已获得锁但轨迹结束时未提交" % partition_id,
                    details={"tx_state": tx_state},
                )

    def _wait_context_for_partition(self, partition_id: str, wait_id: str) -> bool:
        context = self._wait_context.get(wait_id)
        return bool(context and context.get("partition") == partition_id)


def run_scenario(scenario: Scenario) -> EngineResult:
    return Engine(scenario).run()


def run_dict(data: Dict[str, Any]) -> EngineResult:
    return Engine(Scenario.from_dict(data)).run()


def load_scenario(path: str) -> Scenario:
    import json
    import os

    with open(os.path.expanduser(path), "r", encoding="utf-8") as handle:
        return Scenario.from_dict(json.load(handle))


def run_file(path: str) -> EngineResult:
    return Engine(load_scenario(path)).run()
