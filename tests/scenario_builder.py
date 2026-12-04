"""Small fluent builder for in-memory scenario dictionaries used by tests."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from partition_fsm.engine import EngineResult, run_dict


def range_bound(lo: Any, hi: Any, column: str = "k", **flags: Any) -> Dict[str, Any]:
    bound = {"type": "range", "column": column, "lo": lo, "hi": hi}
    bound.update(flags)
    return bound


def list_bound(*values: Any, column: str = "k") -> Dict[str, Any]:
    return {"type": "list", "column": column, "values": list(values)}


def hash_bound(modulus: int, remainder: int, column: str = "k") -> Dict[str, Any]:
    return {"type": "hash", "column": column, "modulus": modulus, "remainder": remainder}


class ScenarioBuilder:
    def __init__(self, name: str = "test-scenario", mode: str = "phase_gated") -> None:
        self.data: Dict[str, Any] = {
            "name": name,
            "visibility_mode": mode,
            "tables": [],
            "partitions": [],
            "constraints": [],
            "indexes": [],
            "transactions": [],
            "locks": [],
            "events": [],
        }

    def table(self, table_id: str, name: Optional[str] = None,
              domain: Optional[Dict[str, Any]] = None,
              expected: Optional[List[str]] = None,
              kind: str = "partitioned", key_column: str = "k") -> "ScenarioBuilder":
        spec: Dict[str, Any] = {
            "id": table_id,
            "name": name or table_id,
            "kind": kind,
            "key_column": key_column,
        }
        if domain is not None:
            spec["domain"] = domain
        if expected is not None:
            spec["expected_partitions"] = expected
        self.data["tables"].append(spec)
        return self

    def partition(self, partition_id: str, parent: Optional[str] = None,
                 bound: Optional[Dict[str, Any]] = None, row_count: int = 0,
                 keys: Optional[List[Any]] = None, name: Optional[str] = None,
                 initial_state: Optional[str] = None) -> "ScenarioBuilder":
        spec: Dict[str, Any] = {
            "id": partition_id,
            "name": name or partition_id,
            "parent": parent,
            "bound": bound or range_bound(0, 1),
            "row_count": row_count,
            "keys": list(keys or []),
        }
        if initial_state is not None:
            spec["initial_state"] = initial_state
        self.data["partitions"].append(spec)
        return self

    def constraint(self, constraint_id: str, target: str,
                   kind: str = "partition_bound", validated: bool = True,
                   referenced: Optional[str] = None,
                   name: Optional[str] = None) -> "ScenarioBuilder":
        spec: Dict[str, Any] = {
            "id": constraint_id,
            "target": target,
            "kind": kind,
            "name": name or constraint_id,
            "validated": validated,
        }
        if referenced is not None:
            spec["referenced"] = referenced
        self.data["constraints"].append(spec)
        return self

    def index(self, index_id: str, table: str, parent_index: Optional[str] = None,
              switched: bool = True, unique: bool = False) -> "ScenarioBuilder":
        self.data["indexes"].append({
            "id": index_id,
            "table": table,
            "name": index_id,
            "parent_index": parent_index,
            "switched": switched,
            "unique": unique,
        })
        return self

    def transaction(self, tx_id: str, kind: str = "other", start: int = 0,
                   snapshot: Optional[int] = None, end: Optional[int] = None) -> "ScenarioBuilder":
        spec: Dict[str, Any] = {"id": tx_id, "kind": kind, "start": start}
        if snapshot is not None:
            spec["snapshot"] = snapshot
        if end is not None:
            spec["end"] = end
        self.data["transactions"].append(spec)
        return self

    def lock(self, lock_id: str, relation: str, mode: str = "access_share",
             holder: str = "", acquired_at: int = 0,
             released_at: Optional[int] = None) -> "ScenarioBuilder":
        spec: Dict[str, Any] = {
            "id": lock_id,
            "relation": relation,
            "mode": mode,
            "holder": holder,
            "acquired_at": acquired_at,
        }
        if released_at is not None:
            spec["released_at"] = released_at
        self.data["locks"].append(spec)
        return self

    def event(self, time: int, event_type: str, **payload: Any) -> "ScenarioBuilder":
        event: Dict[str, Any] = {"time": time, "type": event_type}
        event.update(payload)
        self.data["events"].append(event)
        return self

    def build(self) -> Dict[str, Any]:
        return self.data

    def run(self) -> EngineResult:
        return run_dict(self.data)


def example_path(filename: str) -> str:
    from pathlib import Path

    return str(Path(__file__).resolve().parent.parent / "examples" / filename)
