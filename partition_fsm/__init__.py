"""partition_fsm — offline partition attach/detach visibility state machine.

Public API::

    from partition_fsm import Scenario, Engine, run_dict, run_file
    from partition_fsm.report import render_text, render_json

The package never connects to a database.  It replays declarative scenario
traces and computes per-time-slice queryable partition sets, duplicate rows,
missing partitions and ordered rollback plans.
"""

from .bounds import (
    Bound,
    HashBound,
    ListBound,
    Overlap,
    RangeBound,
    ScenarioError as BoundScenarioError,
    parse_bound,
    range_gaps,
)
from .engine import (
    Engine,
    EngineResult,
    QueryView,
    SliceView,
    load_scenario,
    run_dict,
    run_file,
    run_scenario,
)
from .model import (
    AttachState,
    Event,
    Incident,
    IndexSpec,
    LockMode,
    LockSpec,
    PartitionSpec,
    Scenario,
    ScenarioError,
    TableSpec,
    TxSpec,
    VisibilityMode,
    VisiblePartition,
)
from .recovery import RecoveryPlan, RecoveryStep, build_recovery_plan
from .state_machine import PartitionFSM

__version__ = "1.0.0"
__all__ = [
    "AttachState",
    "Bound",
    "BoundScenarioError",
    "Engine",
    "EngineResult",
    "Event",
    "HashBound",
    "Incident",
    "IndexSpec",
    "ListBound",
    "LockMode",
    "LockSpec",
    "Overlap",
    "PartitionFSM",
    "PartitionSpec",
    "QueryView",
    "RangeBound",
    "RecoveryPlan",
    "RecoveryStep",
    "Scenario",
    "ScenarioError",
    "SliceView",
    "TableSpec",
    "TxSpec",
    "VisibilityMode",
    "VisiblePartition",
    "build_recovery_plan",
    "load_scenario",
    "parse_bound",
    "range_gaps",
    "run_dict",
    "run_file",
    "run_scenario",
]
