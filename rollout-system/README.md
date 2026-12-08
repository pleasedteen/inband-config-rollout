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
- 控制器重启后从 SQLite 读出未完成的发布，工作线程自动接手。
- **原批归属与额度**：提交时把规划出的原始批次逐行写入 `batch_log`（稳定
  `batch_id=fw-e<epoch>-b<seq>`、成员、`counted` 标志）。执行器始终按这些原始批次
  续跑：批次内部分节点已生效时，发现对账只补发缺失切换；一个批次只在
  `counted 0→1` 的事务里把 `batches_used` 加一，因此超时、丢回执、重复投递/确认、
  进程重启都不会让同一批重复占额，也不会让 `batches_used` 超过 `forward_window`。
  所有已执行批次的成员数始终 ≤ `--batch-cap`。
- **代次栅栏防迟到旧指令**：发布与回退各有单调 `write_gen`；切换指令携带该代次，
  节点在 `NodeStore` 持久化 `fence_gen`，更旧代次、且未在落账表中的切换一律返回
  `stale` 且不写版本。回退开始时控制器先向**所有节点**（包括无需反向切换、本就
  处于发布前版本的节点）广播 `op:"fence"` 屏障，再逐批回退；于是在途的旧批指令
  （例如延迟到回退终态之后才在节点 handler 中生效）会被拒绝，不能改写回退结果，
  也不会破坏版本感知链路的双向可达性。故障注入的 delay/drop/ackloss 只作用于
  `op:"switch"`，栅栏与只读通道不受影响。
- 暂停在批次边界（及批次内派发前）生效，确认后各节点生效版本保持稳定直到继续/回退。
- 测试可调的计时旋钮（默认值不变）：`ROLLOUT_HTTP_TIMEOUT`、
  `ROLLOUT_DISPATCH_RETRIES`、`ROLLOUT_BACKOFF`，供离线断言命令压缩长延迟场景。

## 目录结构

```
app/
  model.py        拓扑、版本感知链路、双向可达、批次全子集安全性
  planner.py      正向 / 回退分批 BFS 规划与发布前拒绝
  transport.py    HTTP 逐跳转发、链路实时校验、发现、只读代查、故障开关
  store.py        控制器与节点的 SQLite 持久化
  engine.py       对账接管、批次执行、暂停/继续/回退状态机
  controller.py   控制器：HTTP 守护进程 + 一次性 CLI
  entry.py        固定入口进程（配置不变）
  node.py         本地节点进程（持久化生效版本、幂等切换）
scripts/
  fixture.py      故障夹具：进程启停/重启、丢包、回执丢失、延迟
topologies/
  demo.json          入口 + 4 节点的网状演示拓扑
  impossible.json    必然无法收敛的链式拓扑（用于验证发布前拒绝）
  release-spec.json  演示发布规格
tests/
  test_e2e.py        真实 OS 进程的端到端测试（6 个场景）
  check_planner.py   规划器独立检查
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

```bash
python3 -I tests/test_e2e.py
```

该测试用真实 OS 进程跑完整链路，在普通机器上约 25–30 秒完成，覆盖：

1. 正常分批发布（含版本变化导致的路径改变）
2. 暂停冻结生效版本、继续后完成
3. 指令回执丢失 / 生效回执丢失 → 幂等重试自愈
4. 节点重启 + 控制器重启 → 基于实际生效版本对账接管
5. 正向窗口用尽后仍能完整回退，且回退不占正向批次
6. 不可达的发布在首个节点切换前被拒绝（节点版本保持不变）

规划器的独立、快速检查：

```bash
python3 -I tests/check_planner.py
```

### 批次归属 / 额度 / 可达性 / 回退终态的单命令断言（≤80 秒）

```bash
python3 -I tests/verify_guarantees.py
```

这是与发布批次故障语义一一对应的**一条离线命令**：脚本用标准库自举一套私有
（端口自动避让）真实进程舰队与控制器，注入“首批部分生效 + 丢包/丢回执/2.8s 超时
延迟 + 节点重启 + 控制器重启”和“旧批指令长延迟、未决期间请求回退”两类故障，
约 35–40 秒跑完并打印 32 条带 `[PASS]/[FAIL]` 的可读断言，最后输出
`RESULT: PASS` 与退出码 0/1。四个断言组为：

1. **批次归属**：原始 4 批的 `batch_id/顺序/成员` 在台账中逐行保留；8 个
   节点级切换各只有一个确定性 `cmd_id`，节点落账恰好两次正向切换；真实延迟的
   在途旧指令被栅栏拒绝并在节点日志留证。
2. **额度**：`batches_used=4` 恰好等于用满窗口的原计划批数；台账 `counted`
   行数、`batch_completed` 事件数与之一致；重复投递/确认/重启不增额；回退保留
   已用正向额度；所有批次成员数 ≤ 2；第二发布同样受上限约束。
3. **可达性**：后台线程每 0.4s 对当前生效版本做版本感知 BFS（70+ 次采样零违规），
   并在完成态、回退态、迟到指令冲击后经入口 `/discover` 实证全部节点可达。
4. **回退终态**：回退后四节点全部回到各自 `old`；8 条 gen=1 迟到指令（含会导致
   n3 断链的 `n3->new`）与上一代 gen=3 指令全部返回 `stale` 且零写入；四节点
   持久化栅栏均推进到回退代次；落账表无迟到指令。

脚本只访问 `127.0.0.1`，数据目录在临时目录中、结束自动清理（设置
`ROLLOUT_VERIFY_KEEP=1` 可保留现场）；从任意工作目录用绝对路径运行也可以。

## 持久化与状态位置

- 控制器：`<data-dir>/controller.db`（发布状态机、每节点确认版本、指令记录、事件日志）
- 节点：`<data-dir>/nodes/<node>.db`（生效版本、期望版本、已应用指令落账表）
- 进程日志与 PID：`<data-dir>/logs/`、`<data-dir>/pids/`
