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

### 两项互不重叠的发布可并行（`app/model.py: is_jointly_safe` + `app/engine.py`）

- 同一拓扑上可以同时存在**多个发布**，每个发布只管一组**互不重叠**的节点，并各自
  携带自己的状态、单批节点数上限、维护窗口额度与事件流。
- 组与组之间虽然不共享节点，但共享**跨组链路**：某一组的下一个安全批次是否安全，
  取决于另一组节点正处在哪个版本。因此控制器每轮先对账，再问一个联合问题——
  *两边未决变更按**任意顺序**完成时，入口到全网是否始终双向可达*——用
  `is_jointly_safe`（枚举并集的每个中间子集）判定。
  - 联合安全 → 两组批次**同时进入在途窗口**（`joint_batches_dispatched` 事件）。
  - 联合不安全 → 只让一组前进，另一组记录 `wait_reason`，说明它与哪一批冲突、哪个
    中间态会让哪些节点不可达；冲突消除后自动清除该原因并继续（其余批次并不同时在途）。
- 派发前会用**实时发现到的版本**复核每个批次（过期计划会被重排而非照发）。
- 提交会拒绝节点组重叠或拓扑不一致的第二项发布；两项发布共用固定入口，运维命令
  （暂停/继续/回退/进度）都可带 `release_id` 精确定位。

### 分组分批规划（`app/planner.py`）

- 每个节点有自己的版本链：`发布前版本 → (可选中转版本) → 目标版本`；规划以发布的
  节点组为单位，组外节点固定在其当前发现版本上参与连通性判断。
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
- 暂停在批次边界（及批次内派发前）生效，确认后各节点生效版本保持稳定直到继续/回退。

## 目录结构

```
app/
  model.py        拓扑、版本感知链路、双向可达、批次全子集安全性
  planner.py      分组正向 / 回退分批 BFS 规划与发布前拒绝
  transport.py    HTTP 逐跳转发、链路实时校验、发现、只读代查、故障开关
  store.py        控制器与节点的 SQLite 持久化
  engine.py       多发布对账接管、联合安全仲裁、批次执行、暂停/继续/回退状态机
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
  test_e2e.py          真实 OS 进程的端到端测试（单发布 6 个场景）
  test_concurrency.py  两项互不重叠发布的并发测试（4 个场景）
  verify_all.py        一条命令跑完规划器 + 两个端到端套件（<80 秒）
  check_planner.py     规划器独立检查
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

### 5.5 两项互不重叠的发布并行

```bash
# 发布 A：节点组 {n1,n4}；发布 B：节点组 {n2,n3}。两组互不重叠，共用固定入口。
python3 -I app/controller.py submit --topology topologies/demo.json \
  --spec spec-a.json --batch-cap 2 --forward-window 2 --release-id A
python3 -I app/controller.py submit --topology topologies/demo.json \
  --spec spec-b.json --batch-cap 2 --forward-window 2 --release-id B

python3 -I app/controller.py progress                 # 列出所有发布 + 选中项的详情
python3 -I app/controller.py pause  --release-id A    # 只冻结 A，B 可继续
python3 -I app/controller.py resume --release-id A
python3 -I app/controller.py rollback --release-id A  # 只回退 A，不占正向额度
```

- 某项被暂停并**确认**（接口返回 `confirmed=true`，表示该发布没有在途批次）后，它的
  节点生效版本保持稳定，兼容的另一项可继续推进。
- `progress` 里每个发布都有 `wait_reason`（当前阻塞原因）与 `last_wait_reason`
  （最近一次非空原因，便于事后解释）：并发裁决为等待时会显示与哪批冲突、哪个中间态
  会导致哪些节点不可达。
- 控制器重启后，从 SQLite 读出**所有**未完成发布，按各自已用额度独立接手推进。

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
python3 -I tests/verify_all.py
```

一条命令、完全离线（真实 OS 进程 + SQLite + 本地 HTTP，无外部依赖），普通机器上
约 60–70 秒完成：先跑规划器检查，再顺序跑两个端到端套件（两套都会占用拓扑里 11000-
11004 的固定节点端口，所以必须顺序执行）。覆盖*安全并发、冲突等待、重启恢复后的
独立回退*以及原有单发布回归。

### 并发套件 `tests/test_concurrency.py`（两项互不重叠发布）

1. **安全并发**：两组各自提交（先起于暂停再一次性恢复），首轮即同时看到两边的待决
   批次；`is_jointly_safe` 判定联合安全后，两组批次**同时进入在途窗口**，各自在自己的
   维护窗口内完成。随后只回退 A，验证 B 的节点不受影响。
2. **冲突等待**：两组首轮批次联合不安全（`{n1:new}` 与 `{n2:new}` 会切断 n3/n4 与
   入口的联系）；控制器只放行一组，另一组显示 `wait_reason`（含冲突中间态），冲突消失
   后两组都在各自窗口内完成。
3. **暂停兼容**：A 以暂停态提交，B 正常推进完成；期间 A 的节点版本保持不变，恢复后
   A 才完成。
4. **重启恢复 + 独立回退**：两组都推进至少一批后一并暂停，控制器被重启；新进程从
   `batches_used` 接手各自未决批次并完成，然后分别独立回退到各自发布前版本（不占
   正向额度）。

### 单发布回归套件 `tests/test_e2e.py`

该测试用真实 OS 进程跑完整链路，在普通机器上约 25–40 秒完成，覆盖：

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

## 持久化与状态位置

- 控制器：`<data-dir>/controller.db`（每个发布一行的状态机/额度/等待原因、共享的每节点
  确认版本、指令记录、按发布归属的事件日志）
- 节点：`<data-dir>/nodes/<node>.db`（生效版本、期望版本、已应用指令落账表）
- 进程日志与 PID：`<data-dir>/logs/`、`<data-dir>/pids/`
