"""Partition lifecycle state machine.

The machine models the staged attach/detach protocol used by the scenario
trace:

* attach:  ``detached -> wait_lock -> running -> constraint_validated
            -> fk_switched -> index_switched -> attached``
* failure: any attach phase -> ``attach_failed`` (recovery compensates in
  reverse phase order);
* detach:  ``attached -> detach_wait_lock -> detach_running -> detached``;
  an abort returns the partition to ``attached`` because membership is only
  changed at commit.

The machine is pure state: it never reads events directly and never touches
the network or a database.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .model import AttachState, PartitionSpec


@dataclass
class TransitionRecord:
    tick: int
    from_state: str
    to_state: str
    action: str
    detail: Dict[str, Any] = field(default_factory=dict)


class InvalidTransition(Exception):
    pass


class PartitionFSM:
    """Runtime lifecycle state for one partition."""

    def __init__(self, spec: PartitionSpec) -> None:
        self.spec = spec
        self.partition_id = spec.id
        self.parent_id = spec.parent
        if spec.parent and spec.initial_state == AttachState.ATTACHED.value:
            self.state = AttachState.ATTACHED.value
        elif spec.initial_state == AttachState.DETACHED.value or not spec.parent:
            self.state = AttachState.DETACHED.value
        else:
            self.state = spec.initial_state

        # Runtime status of the switchable objects belonging to this partition.
        self.constraint_status: Dict[str, str] = {}
        self.fk_status: Dict[str, str] = {}
        self.index_status: Dict[str, str] = {}
        self.validated_constraint_order: List[str] = []
        self.switched_fk_order: List[str] = []
        self.switched_index_order: List[str] = []

        self.attach_tx: Optional[str] = None
        self.detach_tx: Optional[str] = None
        self.failure: Optional[Dict[str, Any]] = None
        self.history: List[TransitionRecord] = []

    # ------------------------------------------------------------------ utils
    def _transition(self, tick: int, to_state: str, action: str,
                    **detail: Any) -> None:
        record = TransitionRecord(
            tick=tick, from_state=self.state, to_state=to_state,
            action=action, detail=detail,
        )
        self.state = to_state
        self.history.append(record)

    def record_constraint(self, constraint_id: str, status: str) -> None:
        self.constraint_status[constraint_id] = status

    def record_fk(self, constraint_id: str, status: str) -> None:
        self.fk_status[constraint_id] = status

    def record_index(self, index_id: str, status: str) -> None:
        self.index_status[index_id] = status

    # ------------------------------------------------------------ attach flow
    def attach_begin(self, tick: int, tx_id: str, parent_id: Optional[str]) -> None:
        if parent_id:
            self.parent_id = parent_id
        self.attach_tx = tx_id
        self.failure = None
        self._transition(tick, AttachState.ATTACH_WAIT_LOCK.value, "attach_begin",
                         tx=tx_id, parent=self.parent_id)

    def locks_granted(self, tick: int) -> None:
        if self.state == AttachState.ATTACH_WAIT_LOCK.value:
            self._transition(tick, AttachState.ATTACH_RUNNING.value, "locks_granted")
            self._recompute_attach_phase(tick)
        elif self.state == AttachState.DETACH_WAIT_LOCK.value:
            self._transition(tick, AttachState.DETACH_RUNNING.value, "locks_granted")

    def constraint_validated(self, tick: int, constraint_id: str) -> None:
        self.constraint_status[constraint_id] = "validated"
        if constraint_id not in self.validated_constraint_order:
            self.validated_constraint_order.append(constraint_id)
        if self.state == AttachState.ATTACH_RUNNING.value:
            self._recompute_attach_phase(tick)
        elif self.state == AttachState.ATTACH_WAIT_LOCK.value:
            # Progress is recorded; the phase advances once locks are granted.
            pass

    def constraint_failed(self, tick: int, constraint_id: str, reason: str) -> None:
        self.constraint_status[constraint_id] = "failed"
        self.failure = {
            "kind": "constraint_failed",
            "constraint_id": constraint_id,
            "reason": reason,
            "tick": tick,
        }
        self._transition(tick, AttachState.ATTACH_FAILED.value, "constraint_failed",
                         constraint=constraint_id, reason=reason)

    def fk_switched(self, tick: int, constraint_id: str) -> None:
        self.fk_status[constraint_id] = "switched"
        if constraint_id not in self.switched_fk_order:
            self.switched_fk_order.append(constraint_id)
        if self.state in (
            AttachState.ATTACH_CONSTRAINT_OK.value,
            AttachState.ATTACH_FK_DONE.value,
            AttachState.ATTACH_RUNNING.value,
        ):
            self._recompute_attach_phase(tick)

    def fk_failed(self, tick: int, constraint_id: str, reason: str) -> None:
        self.fk_status[constraint_id] = "failed"
        self.failure = {"kind": "fk_failed", "constraint_id": constraint_id,
                       "reason": reason, "tick": tick}
        self._transition(tick, AttachState.ATTACH_FAILED.value, "fk_failed",
                         constraint=constraint_id, reason=reason)

    def index_switched(self, tick: int, index_id: str) -> None:
        self.index_status[index_id] = "switched"
        if index_id not in self.switched_index_order:
            self.switched_index_order.append(index_id)
        if self.state in (
            AttachState.ATTACH_CONSTRAINT_OK.value,
            AttachState.ATTACH_FK_DONE.value,
            AttachState.ATTACH_INDEX_DONE.value,
            AttachState.ATTACH_RUNNING.value,
        ):
            self._recompute_attach_phase(tick)

    def index_failed(self, tick: int, index_id: str, reason: str) -> None:
        self.index_status[index_id] = "failed"
        self.failure = {"kind": "index_failed", "index_id": index_id,
                        "reason": reason, "tick": tick}
        self._transition(tick, AttachState.ATTACH_FAILED.value, "index_failed",
                         index=index_id, reason=reason)

    def _recompute_attach_phase(self, tick: int) -> None:
        """Advance the attach phase as far as the recorded switches allow."""
        if self.state not in (
            AttachState.ATTACH_RUNNING.value,
            AttachState.ATTACH_CONSTRAINT_OK.value,
            AttachState.ATTACH_FK_DONE.value,
            AttachState.ATTACH_INDEX_DONE.value,
        ):
            return
        if not self.constraints_ready():
            target = AttachState.ATTACH_RUNNING.value
        elif not self.fk_ready():
            target = AttachState.ATTACH_CONSTRAINT_OK.value
        elif not self.indexes_ready():
            target = AttachState.ATTACH_FK_DONE.value
        else:
            target = AttachState.ATTACH_INDEX_DONE.value
        if target != self.state:
            self._transition(tick, target, "phase_advance")

    def constraints_ready(self) -> bool:
        if not self.constraint_status:
            # No tracked constraint: the bound gate is trivially satisfied.
            return True
        return all(status == "validated" for status in self.constraint_status.values())

    def fk_ready(self) -> bool:
        if not self.fk_status:
            return True
        return all(status == "switched" for status in self.fk_status.values())

    def indexes_ready(self) -> bool:
        if not self.index_status:
            return True
        return all(status == "switched" for status in self.index_status.values())

    def phase_gate_open(self) -> bool:
        """True once the data/bound constraint has been validated."""
        return self.state in (
            AttachState.ATTACH_CONSTRAINT_OK.value,
            AttachState.ATTACH_FK_DONE.value,
            AttachState.ATTACH_INDEX_DONE.value,
        )

    def commit_attach(self, tick: int) -> None:
        self._transition(tick, AttachState.ATTACHED.value, "commit_attach",
                         tx=self.attach_tx)
        self.attach_tx = None

    def abort_attach(self, tick: int, reason: str = "transaction aborted") -> None:
        if self.state == AttachState.ATTACHED.value:
            self.attach_tx = None
            return
        self.failure = {"kind": "tx_aborted", "reason": reason, "tick": tick}
        self._transition(tick, AttachState.ATTACH_FAILED.value, "abort_attach",
                         tx=self.attach_tx, reason=reason)
        self.attach_tx = None

    # ------------------------------------------------------------ detach flow
    def detach_begin(self, tick: int, tx_id: str) -> None:
        self.detach_tx = tx_id
        self._transition(tick, AttachState.DETACH_WAIT_LOCK.value, "detach_begin",
                         tx=tx_id)

    def commit_detach(self, tick: int) -> None:
        self._transition(tick, AttachState.DETACHED.value, "commit_detach",
                         tx=self.detach_tx)
        self.detach_tx = None

    def abort_detach(self, tick: int, reason: str = "transaction aborted") -> None:
        self._transition(tick, AttachState.DETACH_FAILED.value, "abort_detach",
                         tx=self.detach_tx, reason=reason)
        self._transition(tick, AttachState.ATTACHED.value, "detach_rolled_back",
                         reason=reason)
        self.detach_tx = None

    # ------------------------------------------------------------------ views
    def switch_summary(self) -> Dict[str, Any]:
        return {
            "constraints": dict(self.constraint_status),
            "fk": dict(self.fk_status),
            "indexes": dict(self.index_status),
            "constraint_order": list(self.validated_constraint_order),
            "fk_order": list(self.switched_fk_order),
            "index_order": list(self.switched_index_order),
            "failure": dict(self.failure) if self.failure else None,
        }
