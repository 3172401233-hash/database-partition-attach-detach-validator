"""Domain model and JSON scenario loading for the partition state machine.

A scenario is a fully declarative trace: tables, partitions, constraints,
indexes, transactions, locks and ordered attach/detach events.  Nothing here
touches a database; the JSON documents are plain input data.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional

from .bounds import Bound, parse_bound


PACKAGE_NAME = "partition_fsm"


class VisibilityMode(str, Enum):
    """How in-flight DDL phases influence the live queryable set."""

    PHASE_GATED = "phase_gated"
    MVCC = "mvcc"


class TableKind(str, Enum):
    PARENT = "partitioned"
    ORDINARY = "ordinary"


class LockMode(str, Enum):
    ACCESS_SHARE = "access_share"
    ROW_SHARE = "row_share"
    ROW_EXCLUSIVE = "row_exclusive"
    SHARE_UPDATE_EXCLUSIVE = "share_update_exclusive"
    SHARE = "share"
    SHARE_ROW_EXCLUSIVE = "share_row_exclusive"
    EXCLUSIVE = "exclusive"
    ACCESS_EXCLUSIVE = "access_exclusive"


class TxKind(str, Enum):
    QUERY = "query"
    DDL_ATTACH = "ddl_attach"
    DDL_DETACH = "ddl_detach"
    OTHER = "other"


class TxState(str, Enum):
    DECLARED = "declared"
    ACTIVE = "active"
    COMMITTED = "committed"
    ABORTED = "aborted"


class AttachState(str, Enum):
    """Partition lifecycle states used by :class:`PartitionFSM`."""

    DETACHED = "detached"
    ATTACH_WAIT_LOCK = "attach_wait_lock"
    ATTACH_RUNNING = "attach_running"
    ATTACH_CONSTRAINT_OK = "attach_constraint_validated"
    ATTACH_FK_DONE = "attach_fk_switched"
    ATTACH_INDEX_DONE = "attach_index_switched"
    ATTACHED = "attached"
    ATTACH_FAILED = "attach_failed"
    DETACH_WAIT_LOCK = "detach_wait_lock"
    DETACH_RUNNING = "detach_running"
    DETACH_FAILED = "detach_failed"


# Event type constants used by the replay engine.
EVENT_TX_BEGIN = "TX_BEGIN"
EVENT_TX_COMMIT = "TX_COMMIT"
EVENT_TX_ABORT = "TX_ABORT"
EVENT_LOCK_ACQUIRE = "LOCK_ACQUIRE"
EVENT_LOCK_RELEASE = "LOCK_RELEASE"
EVENT_ATTACH_BEGIN = "ATTACH_BEGIN"
EVENT_DETACH_BEGIN = "DETACH_BEGIN"
EVENT_CONSTRAINT_VALIDATED = "CONSTRAINT_VALIDATED"
EVENT_CONSTRAINT_FAILED = "CONSTRAINT_FAILED"
EVENT_FK_SWITCHED = "FK_SWITCHED"
EVENT_FK_FAILED = "FK_FAILED"
EVENT_INDEX_SWITCHED = "INDEX_SWITCHED"
EVENT_INDEX_FAILED = "INDEX_FAILED"
EVENT_QUERY_RUN = "QUERY_RUN"


@dataclass
class TableSpec:
    id: str
    name: str = ""
    kind: str = TableKind.PARENT.value
    key_column: Optional[str] = None
    domain: Optional[Bound] = None
    expected_partitions: List[str] = field(default_factory=list)


@dataclass
class PartitionSpec:
    id: str
    name: str = ""
    parent: Optional[str] = None
    bound: Optional[Bound] = None
    row_count: int = 0
    keys: List[Any] = field(default_factory=list)
    initial_state: str = AttachState.ATTACHED.value
    notes: str = ""


@dataclass
class ConstraintSpec:
    id: str
    target: str
    kind: str = "partition_bound"  # partition_bound|check|foreign_key|unique
    name: str = ""
    referenced: Optional[str] = None
    validated: bool = True


@dataclass
class IndexSpec:
    id: str
    table: str
    name: str = ""
    parent_index: Optional[str] = None
    unique: bool = False
    switched: bool = True


@dataclass
class TxSpec:
    id: str
    kind: str = TxKind.OTHER.value
    start: int = 0
    snapshot: Optional[int] = None
    end: Optional[int] = None


@dataclass
class LockSpec:
    id: str
    relation: str
    mode: str = LockMode.ACCESS_SHARE.value
    holder: str = ""
    acquired_at: int = 0
    released_at: Optional[int] = None


@dataclass
class Event:
    time: int
    type: str
    payload: Dict[str, Any] = field(default_factory=dict)
    order: int = 0


@dataclass
class Incident:
    """A DDL problem the recovery planner must act on."""

    id: str
    kind: str  # constraint_failed|tx_aborted|partial_attach|lock_wait_unresolved|detach_aborted
    tick: int
    partition_id: Optional[str] = None
    tx_id: Optional[str] = None
    constraint_id: Optional[str] = None
    index_id: Optional[str] = None
    message: str = ""
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass
class VisiblePartition:
    """A partition that is part of the queryable set at one slice/query."""

    partition_id: str
    parent_id: str
    bound: Bound
    state: str
    source: str  # committed | phase_gated | snapshot
    constraint_validated: bool
    fk_switched: bool
    indexes_switched: List[str]
    indexes_pending: List[str]
    ready: bool
    row_count: int
    keys: List[Any] = field(default_factory=list)


class ScenarioError(ValueError):
    pass


def _as_dict_list(value: Any) -> List[Dict[str, Any]]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ScenarioError("expected a list, got %r" % (type(value).__name__,))
    return value


class Scenario:
    """Parsed scenario input."""

    def __init__(
        self,
        name: str = "",
        visibility_mode: str = VisibilityMode.PHASE_GATED.value,
        tables: Optional[Dict[str, TableSpec]] = None,
        partitions: Optional[Dict[str, PartitionSpec]] = None,
        constraints: Optional[Dict[str, ConstraintSpec]] = None,
        indexes: Optional[Dict[str, IndexSpec]] = None,
        transactions: Optional[Dict[str, TxSpec]] = None,
        locks: Optional[List[LockSpec]] = None,
        events: Optional[List[Event]] = None,
    ) -> None:
        self.name = name
        self.visibility_mode = visibility_mode
        self.tables = tables or {}
        self.partitions = partitions or {}
        self.constraints = constraints or {}
        self.indexes = indexes or {}
        self.transactions = transactions or {}
        self.locks = locks or []
        self.events = events or []

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Scenario":
        if not isinstance(data, dict):
            raise ScenarioError("scenario document must be a JSON object")
        visibility_mode = data.get("visibility_mode", VisibilityMode.PHASE_GATED.value)
        if visibility_mode not in (m.value for m in VisibilityMode):
            raise ScenarioError(
                "visibility_mode must be 'phase_gated' or 'mvcc', got %r"
                % (visibility_mode,)
            )

        tables: Dict[str, TableSpec] = {}
        for raw in _as_dict_list(data.get("tables")):
            table_id = raw.get("id")
            if not table_id:
                raise ScenarioError("each table requires an 'id'")
            domain = parse_bound(raw["domain"], raw.get("key_column")) if raw.get("domain") else None
            tables[table_id] = TableSpec(
                id=table_id,
                name=raw.get("name", table_id),
                kind=raw.get("kind", TableKind.PARENT.value),
                key_column=raw.get("key_column"),
                domain=domain,
                expected_partitions=list(raw.get("expected_partitions", []) or []),
            )

        partitions: Dict[str, PartitionSpec] = {}
        for raw in _as_dict_list(data.get("partitions")):
            pid = raw.get("id")
            if not pid:
                raise ScenarioError("each partition requires an 'id'")
            bound = parse_bound(raw["bound"], raw.get("key_column")) if raw.get("bound") else None
            partitions[pid] = PartitionSpec(
                id=pid,
                name=raw.get("name", pid),
                parent=raw.get("parent"),
                bound=bound,
                row_count=int(raw.get("row_count", 0) or 0),
                keys=list(raw.get("keys", []) or []),
                initial_state=raw.get("initial_state", AttachState.ATTACHED.value),
                notes=raw.get("notes", ""),
            )

        constraints: Dict[str, ConstraintSpec] = {}
        for raw in _as_dict_list(data.get("constraints")):
            cid = raw.get("id")
            if not cid:
                raise ScenarioError("each constraint requires an 'id'")
            constraints[cid] = ConstraintSpec(
                id=cid,
                target=raw.get("target", ""),
                kind=raw.get("kind", "partition_bound"),
                name=raw.get("name", cid),
                referenced=raw.get("referenced"),
                validated=bool(raw.get("validated", True)),
            )

        indexes: Dict[str, IndexSpec] = {}
        for raw in _as_dict_list(data.get("indexes")):
            iid = raw.get("id")
            if not iid:
                raise ScenarioError("each index requires an 'id'")
            indexes[iid] = IndexSpec(
                id=iid,
                table=raw.get("table", ""),
                name=raw.get("name", iid),
                parent_index=raw.get("parent_index"),
                unique=bool(raw.get("unique", False)),
                switched=bool(raw.get("switched", True)),
            )

        transactions: Dict[str, TxSpec] = {}
        for raw in _as_dict_list(data.get("transactions")):
            txid = raw.get("id")
            if not txid:
                raise ScenarioError("each transaction requires an 'id'")
            snapshot = raw.get("snapshot")
            transactions[txid] = TxSpec(
                id=txid,
                kind=raw.get("kind", TxKind.OTHER.value),
                start=int(raw.get("start", 0) or 0),
                snapshot=(int(snapshot) if snapshot is not None else None),
                end=(int(raw["end"]) if raw.get("end") is not None else None),
            )

        locks: List[LockSpec] = []
        for raw in _as_dict_list(data.get("locks")):
            lock_id = raw.get("id")
            if not lock_id:
                raise ScenarioError("each lock requires an 'id'")
            lock_mode = raw.get("mode", LockMode.ACCESS_SHARE.value)
            if lock_mode not in (m.value for m in LockMode):
                raise ScenarioError("unknown lock mode %r" % (lock_mode,))
            locks.append(
                LockSpec(
                    id=lock_id,
                    relation=raw.get("relation", ""),
                    mode=lock_mode,
                    holder=raw.get("holder", ""),
                    acquired_at=int(raw.get("acquired_at", 0) or 0),
                    released_at=(int(raw["released_at"]) if raw.get("released_at") is not None else None),
                )
            )

        events: List[Event] = []
        for order, raw in enumerate(_as_dict_list(data.get("events"))):
            if "time" not in raw or "type" not in raw:
                raise ScenarioError("each event requires 'time' and 'type': %r" % (raw,))
            payload = {key: value for key, value in raw.items() if key not in ("time", "type")}
            events.append(Event(time=int(raw["time"]), type=str(raw["type"]),
                                payload=payload, order=order))
        events.sort(key=lambda event: (event.time, event.order))

        return cls(
            name=data.get("name", ""),
            visibility_mode=visibility_mode,
            tables=tables,
            partitions=partitions,
            constraints=constraints,
            indexes=indexes,
            transactions=transactions,
            locks=locks,
            events=events,
        )

    def max_tick(self) -> int:
        ticks = [event.time for event in self.events]
        ticks.extend(lock.acquired_at for lock in self.locks)
        ticks.extend(lock.released_at or 0 for lock in self.locks)
        ticks.extend(tx.start for tx in self.transactions.values())
        ticks.extend(tx.end or 0 for tx in self.transactions.values())
        return max(ticks, default=0)
