# database-partition-attach-detach-validator

分区表 `ATTACH / DETACH PARTITION` 并发可见性**状态机 + 恢复器**。

> **本项目是离线、确定性的推演/分析工具：不连接任何数据库，不执行 SQL，不发起网络请求，不依赖任何第三方包。**
> 输入是一份描述「分区、父子表、锁、约束、索引、事务、attach/detach 事件」的 JSON 场景；输出是每个时间片的**可查询分区集合**，以及**重复行、缺失分区/覆盖缺口、有序回滚步骤**。

实现目标版本：**Python 3.8.2+**（仅使用标准库；已在 Python 3.8.19 与 Python 3.14 下运行全部测试通过）。

## 这个工具回答什么问题

题述场景在真实分区维护中很常见：

- 对分区 `p_old` 执行 `DETACH` 的事务需要 `ACCESS EXCLUSIVE` 锁，但另一个长查询/旧快照事务仍持有 `p_old` 上的 `ACCESS SHARE` 锁，detach 被阻塞；
- 新分区 `p_new` 的边界约束已经验证通过，但外键、索引尚未全部切换；
- 此时 `ATTACH` 已提交（或在 `phase_gated` 策略下约束门已开），新旧分区边界重叠，查询会**重复扫描/返回重叠键的行**；
- 反过来，若先 detach 旧分区、新分区约束校验失败回滚，键域会出现**覆盖缺口（缺失分区）**；
- 工具需要把整个过程按时间片重放，指出异常出现/消失的时间区间，并给出可执行的**回滚顺序**。

工具不模拟数据库内核的全部行为，而是把上述协议显式建模为可测试的状态机与规则，适合做并发 DDL 预案演练、事故复盘和恢复流程验证。

## 快速开始

```bash
# 运行全部测试（题目要求的命令；裸跑会从当前目录递归发现 tests/）
python -m unittest

# 等价的详细发现方式
python -m unittest discover -v

# 运行内置主场景（并发 DDL + 旧锁阻塞 + 部分切换 + 旧快照）
python -m partition_fsm.cli examples/concurrent_ddl.json

# 约束冲突 -> 覆盖缺口 -> 回滚顺序场景，输出机器可读 JSON
python -m partition_fsm.cli examples/constraint_failure.json --json

# 列出内置示例
python -m partition_fsm.cli --list-examples
```

文本报告包含三部分：每个时间片的可查询集合与锁/等待/异常、查询旧快照视图与漂移、事故与回滚/收敛顺序。加 `--json` 可得到完整结构化结果（`summary / slices / queries / incidents / recovery_plan / errors`）。

## 作为库使用

```python
from partition_fsm import run_file, run_dict
from partition_fsm.report import render_text, render_json

result = run_file("examples/concurrent_ddl.json")
print(render_text(result))      # 中文文本报告
print(render_json(result))      # JSON 字符串

# 也可以直接传 Python dict（与 JSON 同构）
result = run_dict({
    "visibility_mode": "phase_gated",
    "tables": [{"id": "t", "domain": {"type": "range", "lo": 0, "hi": 100}}],
    "partitions": [
        {"id": "p_old", "parent": "t",
         "bound": {"type": "range", "lo": 0, "hi": 100},
         "row_count": 3, "keys": [1, 2, 3]},
    ],
    "transactions": [{"id": "tx_q", "kind": "query", "start": 1, "snapshot": 1}],
    "locks": [{"id": "lk1", "relation": "p_old", "mode": "access_share",
               "holder": "tx_q", "acquired_at": 1, "released_at": 9}],
    "events": [
        {"time": 2, "type": "DETACH_BEGIN", "tx": "tx_det", "partition": "p_old"},
    ],
})

print(result.summary())
for finding in result.slices[8].duplicates:
    print(finding.partition_a, finding.partition_b, finding.duplicate_row_count)
print(result.recovery_plan.rollback_order)
```

## 目录结构

```
partition_fsm/
  bounds.py          # range/list/hash 边界、重叠交集、覆盖缺口数学
  model.py           # 数据类、枚举、Scenario JSON 解析与校验
  locks.py           # 锁兼容矩阵 + 确定性 LockManager（区间锁/等待队列）
  state_machine.py   # PartitionFSM：attach/detach 阶段状态机
  analysis.py        # 重复行、缺失分区/缺口、快照漂移分析
  recovery.py        # RecoveryPlanner：反向补偿回滚顺序 + 全局收敛步骤
  engine.py          # 事件回放引擎：逐 tick 生成 SliceView/QueryView
  report.py         # 中文文本报告与 JSON 渲染
  cli.py             # python -m partition_fsm.cli
examples/
  concurrent_ddl.json    # 主叙事场景
  constraint_failure.json# 约束冲突与缺口/回滚场景
tests/               # 56 个 unittest 用例（无 pytest 依赖）
```

## 核心语义

### 时间片（tick）

- 时间是整数 tick；事件按 `(time, 输入中的顺序)` 排序，同一 tick 内按文档顺序处理。
- 引擎回放 `0 .. max_tick` 的每个整数片；每片产出一个 `SliceView`，记录可查询集合、已提交拓扑、活动锁、锁等待、事务状态、事件记录、重复/缺失/未就绪明细。

### 分区状态机

Attach 正向阶段（阶段可被事件推进，切换对象逐个记录）：

```
detached
  -> attach_wait_lock             （ATTACH_BEGIN，申请父表 SUE + 分区 ACCESS EXCLUSIVE）
  -> attach_running               （锁全部授予）
  -> attach_constraint_validated  （分区边界/检查约束校验通过，路由门打开）
  -> attach_fk_switched           （外键切换完成）
  -> attach_index_switched        （全部关联索引切换完成）
  -> attached                     （TX_COMMIT，写入已提交拓扑）

任意 attach 阶段收到 CONSTRAINT_FAILED / FK_FAILED / INDEX_FAILED 或 TX_ABORT
  -> attach_failed                （恢复器据此生成反向补偿顺序）
```

Detach 正向阶段：

```
attached -> detach_wait_lock -> detach_running -> detached（TX_COMMIT 时移除成员）
TX_ABORT -> detach_failed -> attached（成员关系在提交前不变）
```

### 锁与并发

`locks.py` 实现借鉴 PostgreSQL 表锁冲突矩阵的简化版本，关键规则：

- `ACCESS SHARE`（普通查询/旧快照事务持有）与 `ACCESS EXCLUSIVE`（detach/attach 分区所需）冲突；
- `ACCESS SHARE` 与父表上的 `SHARE UPDATE EXCLUSIVE`（DDL 父表锁）**不**冲突——所以题述场景中阻塞点是旧分区上的锁；
- 声明式锁用区间 `[acquired_at, released_at)` 表示（`released_at` 为空表示持有到结束）；事件 `LOCK_ACQUIRE/LOCK_RELEASE` 可补充动态锁；
- 冲突请求进入 FIFO 等待队列；每个 tick 开始与事件处理后各 pump 一次，阻塞解除即自动授权并推进状态机；
- `TX_COMMIT/TX_ABORT` 会释放该事务的动态锁。

### 可查询集合与旧快照

场景顶层 `visibility_mode` 控制“当前新查询”的可见性策略：

- `phase_gated`（默认，对应题述渐进切换窗口）：可查询集合 = 已提交成员 **+** 约束门已开且事务未失败/中止的在途 attach 分区（标记 `source=phase_gated`，并给出 `ready` 与缺失的 constraint/fk/index）；
- `mvcc`：只包含提交时刻 `<= tick` 的已提交成员，在途 DDL 完全不可见。

每个 `QUERY_RUN` 可通过事务的 `snapshot`（或事件 payload 的 `snapshot`）指定快照 tick；查询按**已提交拓扑历史**在该 tick 求值，因此：

- 旧快照看不到之后才 attach 的分区（`drift.stale_missing`）；
- 旧快照仍能看到之后才 detach 的分区（`drift.stale_visible`）；
- 查询快照内部的边界重叠也会单独输出 `scope=snapshot` 的重复发现。

### 重复行

对同一父表下两两可见分区计算边界交集：

- 两边都提供 `keys` 时，对键集合求交，输出**精确重复键与重复行数**（`exact=true`）；
- 否则用重叠边界宽度占比 × 各分区 `row_count` 估算双重扫描行数（`estimated=true`，并给出两侧重叠行数估计）；
- `range` 支持开闭区间与相邻边界判定；`list` 做值交集；`hash` 做同模余数判定（跨模标记为需键样本）。

### 缺失分区

- **覆盖缺口**：父表 `domain`（range/list 键域）减去所有可见分区边界后的区间/枚举值，附密度估算行数；
- **期望分区缺失**：父表 `expected_partitions` 中的 id 不在可查询集合；
- **快照漂移**：旧快照与运行时刻已提交拓扑的差集。

### 回滚顺序

恢复器为每个事故生成 `IncidentPlan`，步骤按**反向依赖链**编号并带 `depends_on`：

```
中止活动 DDL 事务（如尚未结束）
-> 释放 DDL 事务锁
-> 按切换逆序 revert_index_switch
-> 按切换逆序 revert_fk_switch
-> drop_attach_constraint
-> remove_partition_membership（attach 回滚）/ restore_partition_membership（detach 回滚）
-> verify_coverage
```

另有全局 `resolution_steps`：处理未解决锁等待（等待或终止阻塞者）、消除最终切片的重叠路由、恢复覆盖缺口、最终拓扑校验。输出中的 `recovery_plan.rollback_order` 是扁平化的步骤 id 顺序。

## 输入 JSON 结构

| 字段 | 说明 |
| --- | --- |
| `name` | 场景名称（可选） |
| `visibility_mode` | `phase_gated`（默认）或 `mvcc` |
| `tables[]` | `id`、`name`、`kind`（`partitioned`/`ordinary`）、`key_column`、`domain`（边界对象）、`expected_partitions[]` |
| `partitions[]` | `id`、`parent`（父表 id；`null` 表示独立表）、`bound`、`row_count`、`keys[]`（已知键值，用于精确重复计算）、`initial_state` |
| `constraints[]` | `id`、`target`（分区/表 id）、`kind`（`partition_bound`/`check`/`foreign_key`/`unique`）、`referenced`（外键引用表）、`validated` |
| `indexes[]` | `id`、`table`、`parent_index`（父分区索引 id；有值表示参与 attach 索引切换）、`switched`、`unique` |
| `transactions[]` | `id`、`kind`（`query`/`ddl_attach`/`ddl_detach`/`other`）、`start`、`snapshot`（查询快照 tick）、`end` |
| `locks[]` | `id`、`relation`、`mode`（八种锁模式之一）、`holder`（事务 id）、`acquired_at`、`released_at`（可空） |
| `events[]` | `time`、`type` 及类型相关 payload |

支持的事件类型：`TX_BEGIN / TX_COMMIT / TX_ABORT`、`LOCK_ACQUIRE / LOCK_RELEASE`、`ATTACH_BEGIN / DETACH_BEGIN`、`CONSTRAINT_VALIDATED / CONSTRAINT_FAILED`、`FK_SWITCHED / FK_FAILED`、`INDEX_SWITCHED / INDEX_FAILED`、`QUERY_RUN`。

边界对象示例：

```json
{"type": "range", "column": "k", "lo": 0, "hi": 100, "lo_inclusive": true, "hi_inclusive": false}
{"type": "list", "column": "k", "values": [202401, 202402, 202403]}
{"type": "hash", "column": "k", "modulus": 4, "remainder": 1}
```

最小事件片段：

```json
{"time": 2, "type": "ATTACH_BEGIN", "tx": "tx_attach", "partition": "p_new", "parent": "t_orders"}
{"time": 3, "type": "CONSTRAINT_VALIDATED", "constraint": "c_new_bound"}
{"time": 4, "type": "FK_SWITCHED", "constraint": "c_new_fk"}
{"time": 5, "type": "INDEX_SWITCHED", "index": "idx_new_k"}
{"time": 8, "type": "TX_COMMIT", "tx": "tx_attach"}
```

## 内置示例

- `examples/concurrent_ddl.json`：`p_new` 与 `p_old` 边界完全重叠（相同 6 个键）；`tx_q` 以 t=1 快照持有 `p_old` 的 `ACCESS SHARE` 到 t=13；attach 在 t=3 约束通过、t=4 切外键、t=5/7 逐个切索引、t=8 提交；detach 在 t=9 被锁阻塞，t=13 锁释放后授权，t=14 提交。测试断言重复窗口为 t=3..13、t=9 等待阻塞者为 `tx_q`、`tx_q` 在 t=12 运行时仍只见 `p_old/p_future` 且漂移出 `p_new`、t=14 最终集合为 `[p_future, p_new]`。
- `examples/constraint_failure.json`：t=2 先提交 detach 移除 `p_mid`（出现 `[50,100)` 缺口），t=4 替换分区 `p_repl` 的边界约束因越界键 `999` 失败，t=5 事务中止；恢复计划按 `release_locks -> drop_attach_constraint(c_repl) -> remove_partition_membership(p_repl) -> verify_coverage` 排序，并给出 `restore_coverage` 收敛步骤。

## 测试覆盖

| 测试文件 | 覆盖点 |
| --- | --- |
| `tests/test_bounds.py` | range/list/hash 交集、开闭区间、相邻边界、缺口代数、JSON 解析 |
| `tests/test_locks.py` | 锁兼容矩阵（AS 阻塞 AE、不阻塞父表 SUE、RE 共存等）、区间锁语义、等待/授权/释放 |
| `tests/test_state_machine.py` | attach 阶段推进、约束失败、部分切换后中止、等待锁期间进度重放、detach 阻塞/回滚 |
| `tests/test_concurrent_ddl.py` | 并发 DDL 全时间线、精确重复行、锁阻塞与授权、部分 attach 就绪度、旧快照漂移、MVCC/phase_gated 策略、坏事件容错、JSON 序列化 |
| `tests/test_constraint_conflict.py` | 约束冲突事故、缺口时间区间、失败分区不可见、回滚顺序不变量 |
| `tests/test_old_snapshot.py` | 旧快照漏看新分区、旧快照仍见已 detach 分区、快照内重复作用域 |
| `tests/test_recovery_order.py` | 部分 attach 中止的逆序索引/外键/约束/成员回滚链与依赖、未解决锁等待的收敛步骤 |
| `tests/test_examples.py` | 两个内置示例的端到端不变量 |
| `tests/test_cli_examples.py` | `main()` 与 `python -m partition_fsm.cli` 子进程、文本/JSON/缺省/列出示例/缺文件退出码 |

## 边界与免责

- 本工具是**场景推演与恢复规划器**：事件代表给定的观测或决策结果（例如 `CONSTRAINT_FAILED` 的原因由场景提供），它不会真正执行约束校验、DDL 或 MVCC 快照。
- 锁矩阵与 `phase_gated` 可见性是对题述协议的显式简化建模；`mvcc` 模式则严格按“提交才可见”求值。
- 重复行数在缺少 `keys` 时为基于边界宽度和 `row_count` 的估算，报告中以 `estimated=true` 标注；提供完整键集合时输出精确计数。
- 本项目与任何具体数据库产品无关，运行全程不需要数据库连接或凭据。

## 许可证

随仓库现有许可证（如无特殊声明，按仓库初始提交的许可条款使用）。
