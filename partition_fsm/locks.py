"""Table-lock compatibility model and a tiny deterministic lock manager.

The matrix follows the familiar PostgreSQL table-lock conflict rules: an
``ACCESS SHARE`` lock held by a long running query blocks an
``ACCESS EXCLUSIVE`` detach/attach lock on the same relation, but does not
block the ``SHARE UPDATE EXCLUSIVE`` lock taken on the parent table.

This is a simulation helper, not a lock implementation against a database.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from .model import LockMode, LockSpec


# Conflict matrix: CONFLICTS[requested] = modes held by another transaction
# that would block the request.  The matrix is symmetric.
CONFLICTS: Dict[LockMode, Set[LockMode]] = {
    LockMode.ACCESS_SHARE: {LockMode.ACCESS_EXCLUSIVE},
    LockMode.ROW_SHARE: {LockMode.EXCLUSIVE, LockMode.ACCESS_EXCLUSIVE},
    LockMode.ROW_EXCLUSIVE: {
        LockMode.SHARE_UPDATE_EXCLUSIVE,
        LockMode.SHARE,
        LockMode.SHARE_ROW_EXCLUSIVE,
        LockMode.EXCLUSIVE,
        LockMode.ACCESS_EXCLUSIVE,
    },
    LockMode.SHARE_UPDATE_EXCLUSIVE: {
        LockMode.ROW_EXCLUSIVE,
        LockMode.SHARE_UPDATE_EXCLUSIVE,
        LockMode.SHARE,
        LockMode.SHARE_ROW_EXCLUSIVE,
        LockMode.EXCLUSIVE,
        LockMode.ACCESS_EXCLUSIVE,
    },
    LockMode.SHARE: {
        LockMode.ROW_EXCLUSIVE,
        LockMode.SHARE_UPDATE_EXCLUSIVE,
        LockMode.SHARE_ROW_EXCLUSIVE,
        LockMode.EXCLUSIVE,
        LockMode.ACCESS_EXCLUSIVE,
    },
    LockMode.SHARE_ROW_EXCLUSIVE: {
        LockMode.ROW_EXCLUSIVE,
        LockMode.SHARE_UPDATE_EXCLUSIVE,
        LockMode.SHARE,
        LockMode.SHARE_ROW_EXCLUSIVE,
        LockMode.EXCLUSIVE,
        LockMode.ACCESS_EXCLUSIVE,
    },
    LockMode.EXCLUSIVE: {
        LockMode.ROW_SHARE,
        LockMode.ROW_EXCLUSIVE,
        LockMode.SHARE_UPDATE_EXCLUSIVE,
        LockMode.SHARE,
        LockMode.SHARE_ROW_EXCLUSIVE,
        LockMode.EXCLUSIVE,
        LockMode.ACCESS_EXCLUSIVE,
    },
    LockMode.ACCESS_EXCLUSIVE: set(LockMode),
}


def modes_conflict(requested: LockMode, held: LockMode) -> bool:
    return held in CONFLICTS[requested]


@dataclass
class Lock:
    id: str
    relation: str
    mode: LockMode
    holder: str
    acquired_at: int
    declared: bool = False


@dataclass
class LockWait:
    wait_id: str
    tx: str
    relation: str
    mode: LockMode
    requested_at: int
    purpose: str = ""


@dataclass
class Grant:
    wait_id: Optional[str]
    lock: Lock


@dataclass
class RequestResult:
    granted: bool
    lock: Optional[Lock] = None
    wait: Optional[LockWait] = None
    blockers: List[Lock] = field(default_factory=list)


class LockManager:
    """Tracks interval-declared locks and dynamically requested locks."""

    def __init__(self) -> None:
        self.declared: List[LockSpec] = []
        self.dynamic: Dict[str, Lock] = {}
        self.waits: List[LockWait] = []
        self.early_released: Set[str] = set()
        self._seq = 0

    def seed_declared(self, spec: LockSpec) -> None:
        self.declared.append(spec)

    def _next_id(self, prefix: str) -> str:
        self._seq += 1
        return "%s-%d" % (prefix, self._seq)

    def active_locks(self, tick: int) -> List[Lock]:
        result: List[Lock] = []
        for spec in self.declared:
            if spec.id in self.early_released:
                continue
            if spec.acquired_at <= tick and (
                spec.released_at is None or tick < spec.released_at
            ):
                result.append(
                    Lock(
                        id=spec.id,
                        relation=spec.relation,
                        mode=LockMode(spec.mode),
                        holder=spec.holder,
                        acquired_at=spec.acquired_at,
                        declared=True,
                    )
                )
        for lock in self.dynamic.values():
            result.append(lock)
        result.sort(key=lambda lock: (lock.relation, lock.id))
        return result

    def blockers_for(self, tick: int, tx: str, relation: str, mode: LockMode) -> List[Lock]:
        blockers: List[Lock] = []
        for lock in self.active_locks(tick):
            if lock.relation != relation or lock.holder == tx:
                continue
            if modes_conflict(mode, lock.mode):
                blockers.append(lock)
        return blockers

    def request(
        self,
        tick: int,
        tx: str,
        relation: str,
        mode: LockMode,
        purpose: str = "",
        lock_id: Optional[str] = None,
    ) -> RequestResult:
        blockers = self.blockers_for(tick, tx, relation, mode)
        if not blockers:
            lock = Lock(
                id=lock_id or self._next_id("lock"),
                relation=relation,
                mode=mode,
                holder=tx,
                acquired_at=tick,
                declared=False,
            )
            self.dynamic[lock.id] = lock
            return RequestResult(granted=True, lock=lock)
        wait = LockWait(
            wait_id=self._next_id("wait"),
            tx=tx,
            relation=relation,
            mode=mode,
            requested_at=tick,
            purpose=purpose,
        )
        self.waits.append(wait)
        return RequestResult(granted=False, wait=wait, blockers=blockers)

    def release(self, lock_id: Optional[str] = None, relation: Optional[str] = None,
                holder: Optional[str] = None) -> List[str]:
        """Release a dynamic lock or early-release a declared interval lock."""
        released: List[str] = []
        if lock_id is not None:
            if lock_id in self.dynamic:
                del self.dynamic[lock_id]
                released.append(lock_id)
            else:
                spec_ids = {spec.id for spec in self.declared}
                if lock_id in spec_ids and lock_id not in self.early_released:
                    self.early_released.add(lock_id)
                    released.append(lock_id)
        else:
            for lock_id, lock in list(self.dynamic.items()):
                if relation is not None and lock.relation != relation:
                    continue
                if holder is not None and lock.holder != holder:
                    continue
                del self.dynamic[lock_id]
                released.append(lock_id)
            for spec in self.declared:
                if relation is not None and spec.relation != relation:
                    continue
                if holder is not None and spec.holder != holder:
                    continue
                if spec.id not in self.early_released:
                    self.early_released.add(spec.id)
                    released.append(spec.id)
        return released

    def release_all_for_holder(self, tx: str) -> List[str]:
        return self.release(holder=tx)

    def pump(self, tick: int) -> List[Grant]:
        """Try to grant queued waits in FIFO order against current locks."""
        grants: List[Grant] = []
        remaining: List[LockWait] = []
        for wait in self.waits:
            blockers = self.blockers_for(tick, wait.tx, wait.relation, wait.mode)
            if blockers:
                remaining.append(wait)
                continue
            lock = Lock(
                id=self._next_id("lock"),
                relation=wait.relation,
                mode=wait.mode,
                holder=wait.tx,
                acquired_at=tick,
                declared=False,
            )
            self.dynamic[lock.id] = lock
            grants.append(Grant(wait_id=wait.wait_id, lock=lock))
        self.waits = remaining
        return grants

    def wait_views(self, tick: int) -> List[Dict[str, object]]:
        views: List[Dict[str, object]] = []
        for wait in self.waits:
            blockers = self.blockers_for(tick, wait.tx, wait.relation, wait.mode)
            views.append(
                {
                    "wait_id": wait.wait_id,
                    "tx": wait.tx,
                    "relation": wait.relation,
                    "mode": wait.mode.value,
                    "requested_at": wait.requested_at,
                    "purpose": wait.purpose,
                    "blockers": [
                        {
                            "lock_id": lock.id,
                            "holder": lock.holder,
                            "mode": lock.mode.value,
                            "relation": lock.relation,
                        }
                        for lock in blockers
                    ],
                }
            )
        return views

    def lock_views(self, tick: int) -> List[Dict[str, object]]:
        return [
            {
                "lock_id": lock.id,
                "relation": lock.relation,
                "mode": lock.mode.value,
                "holder": lock.holder,
                "acquired_at": lock.acquired_at,
                "declared": lock.declared,
            }
            for lock in self.active_locks(tick)
        ]
