# 本地转发节点的分批配置发布系统

一套纯 Python 标准库实现的配置发布系统。所有进程跑在本机，控制消息**只从固定入口
（entry）进入**，再逐跳沿当前可用的转发链路送达节点。链路是否可用取决于链路两端
**当前生效的版本**是否互相接受，因此节点切换版本会改变后续控制消息的实际路径。

## 设计要点

### 版本感知的链路（`app/model.py`）

- 每个节点对自己的每个版本声明“接受哪些邻居版本”；入口的配置固定不变。
- 一条物理链路只有在**两端都接受对方当前生效版本**时才 up（对称检查，天然保证双向）。
- 可达性 = 从入口在当前 up 链路集合上做 BFS；要求每个节点都可达。

### 每批任意切换顺序都安全（`app/model.py: is_safe_batch`）

一个批次允许多个节点同时切换。无论批次内哪些节点先完成，入口到所有节点都必须保持
双向可达——实现上枚举批次成员的**每一个中间子集**，逐个验证整网连通，再放行该批次。

### 分批规划（`app/planner.py`）

- 每个节点有自己的版本链：`发布前版本 → (可选中转版本) → 目标版本`。
- 正向发布在“每节点沿链走一步 + 单批节点数上限 + 维护窗口内正向批次上限”的约束下，
  用 BFS 搜索能到达目标的安全批次序列；找不到就在**首个节点切换之前拒绝**。
- 回退复用同一组版本，沿反向链（可经过中转版本）分批回到各自的发布前版本；
  回退 BFS **没有深度限制**，所以即使正向窗口已用完，回退仍能发起并完成，
  且回退批次不占用正向窗口计数。

### 经入口的逐跳控制通道（`app/transport.py`）

- 控制器不直连节点，而是把带显式 `path` 的指令 POST 给入口，由各进程逐跳转发。
- 每一跳转发前都实时拉取下一跳的生效版本并重新校验链路；路径过期会在第一条
  断掉的链路上失败，控制器随后对账并重试。
- 只读通道（`/version`、`/discover`、`/applied/...`）与控制指令通道分离，
  注入的丢包/回执丢失只作用于真正在目标节点生效的切换指令。

### 故障接管（`app/engine.py` + `app/store.py`）

- 控制器与节点都用 **SQLite（WAL 模式）**持久化。
- 每个工作周期先经入口做一次发现（只跨当前 up 链路的 TTL 泛洪），以发现到的
  实际生效版本为唯一事实来源；发现不完整时相关节点标记为“待核实”并等待网络恢复。
- 切换指令携带确定性 `cmd_id`，节点用落账表去重；回执丢失、重复投递、控制器或节点
  重启后，重试都会收敛到同一结果，不会重复切换。
- **批次账本**：每个批次在第一条指令发出**之前**就写入 SQLite（`batches` 表，
  `in_progress`）。因此“只生效了部分节点、整批还没记账”的超时或控制器重启，
  会接管同一批：同样的 `batch_id`、同样的 `cmd_id`，只补发未确认的成员，
  **不会另起一批**。完成计数按批次的“登记”一次计账，重试/接管/重启都只扣一次。
- 控制器重启后从 SQLite 读出未完成的发布，工作线程自动接手；`in_progress`
  批次先被接管完成，之后的派发仍受单批节点数上限约束。
- **判断双向可达时计入可能迟到的切换**：已发出但尚未确认的指令被视为
  “可能迟到”（`_late_switches`），规划与批次安全检查对它们的每种落地组合都
  验证连通性（`model.is_safe_batch(..., pending=...)`），不会因为忽略慢指令而误判安全。
- 暂停在批次边界（及批次内派发前）生效，确认后各节点生效版本保持稳定直到继续/回退。
- **回退先于放行**：回退开始时控制器先把状态切换为 `rolling_back`（阻断后续正向派发），
  再经入口把回退/围栏控制消息送到每个节点（固定入口 + 当前可用链路），对所有节点
  （包括本就不需要移动的节点）落一个持久的“回退围栏”。回退批次不占正向窗口，
  即使正向窗口耗尽、旧的正向请求仍被延迟，新控制请求也能在它放行前把各节点恢复到
  各自的发布前版本。回退完成后，任何 epoch 内、晚到的正向请求都会被节点拒绝；
  节点重启后围栏从持久化落账表重建，旧请求同样不能改动生效版本。

## 目录结构

```
app/
  model.py        拓扑、版本感知链路、双向可达、批次全子集安全性（含迟到切换）
  planner.py      正向 / 回退分批 BFS 规划与发布前拒绝（计入迟到切换）
  transport.py    HTTP 逐跳转发、链路实时校验、发现、只读代查、故障开关
  store.py        控制器与节点的 SQLite 持久化（批次账本、指令记录、围栏）
  engine.py       对账接管、批次接管/执行、暂停/继续/回退状态机
  controller.py   控制器：HTTP 守护进程 + 一次性 CLI
  entry.py        固定入口进程（配置不变）
  node.py         本地节点进程（持久化生效版本、幂等切换、持久围栏）
scripts/
  fixture.py      故障夹具：进程启停/重启、丢包、回执丢失、延迟
topologies/
  demo.json          入口 + 4 节点的网状演示拓扑
  impossible.json    必然无法收敛的链式拓扑（用于验证发布前拒绝）
  release-spec.json  演示发布规格
tests/
  test_e2e.py        真实 OS 进程的端到端测试（9 个场景）
  check_planner.py   规划器独立检查
  check_takeover.py  纯离线复现：部分生效、接管计数、回退后放行旧请求
```

## 快速开始

需要 Python 3.11+，仅用标准库，无需安装依赖。下面的命令都在项目根目录执行。

### 1. 启动入口与全部节点

```bash
python3 -I scripts/fixture.py \
  --topology topologies/demo.json --data-dir ./data up
```

### 2. 启动控制器（固定控制入口，默认端口 10990）

```bash
python3 -I app/controller.py serve --db ./data/controller.db --port 10990
```

### 3. 提交一次发布（单批最多 2 节点，维护窗口最多 5 个正向批次）

```bash
python3 -I app/controller.py submit \
  --topology topologies/demo.json \
  --spec topologies/release-spec.json \
  --batch-cap 2 --forward-window 5
```

无法在约束内到达目标时，会在任何节点切换之前返回 409 并说明原因，退出码为 1。

### 4. 查看进度

```bash
python3 -I app/controller.py progress            # 单次
python3 -I app/controller.py progress --watch 20 # 轮询直到进入终态
```

输出包含：发布状态、已用正向批次、每个节点**最近确认的版本**、`verified` 标志
（`false` 即当前版本仍待核实），以及最近的事件流。

### 5. 暂停 / 继续 / 回退

```bash
python3 -I app/controller.py pause
python3 -I app/controller.py resume
python3 -I app/controller.py rollback
```

回退会分批把每个节点恢复到它自己的发布前版本，全程仍受单批节点数上限和双向可达
约束；正向窗口用尽也能回退。

### 6. 故障注入（`scripts/fixture.py fault`）

```bash
# n2 丢弃接下来 2 条切换指令的回执（指令根本没被处理）
python3 -I scripts/fixture.py --topology topologies/demo.json --data-dir ./data fault n2 --drop 2
# n3 已应用切换但丢失接下来 2 条响应（验证幂等重试）
python3 -I scripts/fixture.py --topology topologies/demo.json --data-dir ./data fault n3 --ackloss 2
# 给某节点的切换处理注入 1.5 秒延迟（模拟指令延迟）
python3 -I scripts/fixture.py --topology topologies/demo.json --data-dir ./data fault n3 --delay 1.5
# 重启一个节点（状态由 SQLite 保留）；也可重启 controller
python3 -I scripts/fixture.py --topology topologies/demo.json --data-dir ./data restart n3
```

### 7. 停止与清理

```bash
python3 -I scripts/fixture.py --topology topologies/demo.json --data-dir ./data down   # 停进程，保留状态
python3 -I scripts/fixture.py --topology topologies/demo.json --data-dir ./data clean  # 删除数据目录
```

## 80 秒内给出可读结果的测试命令

### 一条本地离线命令（首选用）

```bash
python3 -I tests/check_takeover.py
```

纯进程内、无子进程、无端口、无长睡眠，约 **0.1 秒**完成，逐条打印 PASS/FAIL，
复现本任务关注的结果：

1. **部分生效 + 接管**：批次在首条指令发出前就持久登记（`in_progress`），仅部分
   成员切换后被“重启”；新控制器接管同一批（同 `batch_id`、同 `cmd_id`），只补发
   未确认成员，不另起一批。
2. **接管计数只扣一次**：无论重复接管、多次重启，正向窗口只按批次“登记”计一次。
3. **后续派发仍遵守批大小上限**：接管后的下一次派发宽度不超过 `batch_cap`。
4. **双向可达计入可能迟到的切换**：在飞但未确认的指令按每种落地组合验证连通性，
   忽略慢指令的“假安全”批次会被拒绝。
5. **回退后放行旧请求**：回退先落持久围栏、再完成；旧正向请求在回退后（甚至节点
   重启后）被拒绝，不能改动生效版本。

真实 OS 进程的端到端命令（约 60 秒，9 个场景，远超 80 秒内可读结果的要求仍足够）：

```bash
python3 -I tests/test_e2e.py
```

覆盖：

1. 正常分批发布（含版本变化导致的路径改变）
2. 暂停冻结生效版本、继续后完成
3. 指令回执丢失 / 生效回执丢失 → 幂等重试自愈
4. 节点重启 + 控制器重启 → 基于实际生效版本对账接管
5. 正向窗口用尽后仍能完整回退，且回退不占正向批次
6. 不可达的发布在首个节点切换前被拒绝（节点版本保持不变）
7. 部分生效批次被接管，接管不产生额外批次、计数只扣一次
8. 控制器在批次在飞时被杀 → 重启接管同一批，窗口仍只计一次
9. 回退完成围栏后放行旧正向请求 → 被拒绝；节点重启后重放同一请求仍被拒绝

规划器的独立、快速检查：

```bash
python3 -I tests/check_planner.py
```

## 持久化与状态位置

- 控制器：`<data-dir>/controller.db`（发布状态机、每节点确认版本、指令记录、
  **批次账本（`batches` 表）**、事件日志）
- 节点：`<data-dir>/nodes/<node>.db`（生效版本、期望版本、已应用指令落账表，
  以及**持久围栏**所需的 `(epoch, direction, batch_index)`）
- 进程日志与 PID：`<data-dir>/logs/`、`<data-dir>/pids/`
