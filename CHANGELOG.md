# Changelog

本文件记录 TaskQ 的重要变更。格式参考 [Keep a Changelog](https://keepachangelog.com/)。

## 2026-12-23 关闭之后不再新建分区

`matching.Server` 停止时若有 RPC 或 reconcile 还在途中，它们可能在分区表清空之后新建分区并开始选主。这个分区没有人关闭，
在进程存活期间一直续约分区锁，接手的节点拿不到它，分区里的任务不投递。停止后进程就退出的部署不受影响（锁 3 秒过期）；
在同一进程里停止再启动的部署会遇到。

### 变更

- `partitionManager` 关闭之后，`getOrLoadPartition` 返回 `queue.ErrQueueClosed`，`reconcile` 不再加载分区。

### 测试

- `matching/close_race_test.go`：取分区、reconcile 与关闭并发，结束后没有残留的分区。
- `queue/claimed_row_test.go` 的随机报错测试改在虚拟时间里运行，结果与机器负载无关。

## 2026-12-22 数据库停滞之后分区不再持续过载

数据库停滞几秒（主从切换、锁等待、网络抖动），积压与 poller 攒起来之后，并行读库的 poll 读到的都是同一条最小的可见行，再
逐个在 `transitionMu` 里发投递 UPDATE，只有第一条命中，其余的重新读库。每次投递要付出 poller 个数次读库与 UPDATE，分区追
不上到达速度，负载不降就不恢复。登记 waiter 的 poll、归还租约的调用方和 writer 还各自替 waiter 投递，这些投递没有期限，
poll 早已离开也继续读库，越积越多。Tenuto 的三副本故障注入里 Run 停顿数分钟。

停滞 9 秒、60 个 poller、每秒 60 条任务、10 条连接、每条语句约 4ms 的模拟：此前停滞结束后每秒只投递约 4 条，积压一直增长；
现在约 4 秒清完积压。

### 变更

- 读到的行已由本进程占用（outstanding、respooling、acked）时，`dispatchTask` 不发 UPDATE。取完读到的行仍没有领到任务才
  重新读库；重读仍看到同一行说明它在库里可见，照常投递，不会空转。
- 一次 poll 读取的行数等于正在进行的 poll 个数（最多 10 行，按最近读到的任务大小估计不超过 256 KiB），抢输的 poll 接着取后面的行。只有一个 poll 时仍读一行。读库
  仍然并行：poll 的期限很短，不排在另一次读库之后。
- 给 waiter 投递由每个分区一个常驻 goroutine 完成，登记、归还、写入与可见性扫描只发信号，不再等投递完成。`Close` 等它
  把已提交的投递收尾后返回。
- 可见性重置报错而实际已提交时，超时的投递记为可见性不确定，poll 照常读库。此前分区里没有别的任务时，这个任务不再被读取，
  直到有新任务写入或分区易主。

### 测试

- `queue/claimed_row_test.go`：12 个 poll 读到同样的几行时没有命中 0 行的 UPDATE，读库次数与 poll 个数同阶；重置已提交却
  报错、内存与库不一致时任务照常可领取；存储随机报错，poll 与确认、拒绝、归还、扫描并发时，每个任务最终都被确认。
- `queue/respool_test.go`：给 waiter 投递停在读库上时，写入、登记与 Nack 照常完成。
- `queue/waiter_claim_test.go`：`Close` 等投递收尾，任务放回可见状态，下一个 owner 立即领到。
- `frontend/delivery_stress_test.go`（缺省跳过）：`-race`、150 个任务每轮由 11～17 秒降到约 2.3 秒。

## 2026-11-30 结果不确定的投递由可见性扫描按条件撤回

Tenuto 的端到端故障注入里，MySQL 连接在 `dispatchTask` 的 UPDATE 提交之后、驱动读应答时断开：行在库里已隐藏，
本进程却当作没投递，任务要等可见性超时（默认 60s）才重新出现，实测 Run 停顿约 54s。

### 变更

- `dispatchTask` 的 UPDATE 返回 `ErrTaskNotFound` 以外的错误时，记下这次投递的 `(task_id, dispatched_at)`；
  下一次可见性扫描（每秒一次）用 `UPDATE … SET dispatched_at = NULL WHERE task_id = ? AND dispatched_at = ?`
  条件撤回。UPDATE 实际没提交时行一直可见，可能已被下一次 poll 投出去，条件不成立，不会撤回那次投递、造成重复交付。
  分区易主时没撤回的行由新 owner 的可见性超时兜底。
- 投递时刻截到毫秒，与 `DATETIME(3)` 列一致，条件比较成立。
- 任务已由本进程的已知投递占着（outstanding、respooling、acked）时不记待撤回：两个 poller 读到同一行时，后一次本该命中 0 行的 UPDATE 若报连接错误，它的投递时刻可能与成功的那次落在同一毫秒，按它撤回会撤掉仍在进行的投递。
- 条件撤回失败时下一秒再试，本轮的超时重置照常进行。
- `queue.TaskStore` 新增 `UnDispatchTasksIfDispatchedAt`。自定义 store 需要实现它（`store/gormstore` 已实现）。

### 测试

- `queue/uncertain_dispatch_test.go`：UPDATE 已提交却报错时，任务在一次可见性扫描后可领取；UPDATE 没提交、任务已被
  重新投递时，扫描不撤回、不重复交付。
- `store/gormstore`：SQLite 与 MySQL（`integration` 标签）覆盖条件撤回只作用于 `dispatched_at` 相等的行；
  MySQL 8 上另行手工验证通过。

## 2026-11-12 重试用完的错误可识别；短期限压测区分饥饿与租约丢失

Tenuto 的 2 小时 soak 里，分区换主期间 Activity 的 Ack 返回 `frontend: ack: max retries exceeded`（38 次），错误不带原因，
调用方无法判断它是暂时性失败。同一天 Tenuto 的 `TestTaskQShortDeadlinePollsLoseNoDelivery` 在满载的整套测试里又出现一次
「15s 内只领到 299 个」，失败信息分不清是期限短于一次往返（饥饿）还是租约丢失。

### 变更

- 新增 `frontend.ErrRetriesExhausted`。`Enqueue`、`Ack`、`Nack` 用完重试次数时返回
  `frontend: <op>: max retries exceeded: <最后一次的 gRPC 错误>`，满足 `errors.Is(err, ErrRetriesExhausted)`，
  错误链上带着最后一次的 gRPC 错误（`status.Code(err)` 返回它的 code）。此前 `Ack`、`Nack` 只返回不带原因的文本；`Enqueue` 的文本不变。
- `frontend/delivery_stress_test.go`（`TASKQ_STRESS=1`）：15s 内没领完时记下每个没领到的任务在库里的状态（task_id、
  attempt，已投递还是可见），再换 2 个 1s 期限的消费者排空 5s。可见的任务必须全部领到；丢失的租约在 visibility timeout
  之前一直隐藏，排空之后仍缺任务即失败，失败信息分别列出「已投递但无人持有」与「可见但没被领到」。

### 测试

- `frontend/retries_exhausted_test.go`：owner 对 Ack、Nack、AddTask 一直返回 `FailedPrecondition` / `Unavailable` /
  `Aborted`，三个调用的错误都满足 `ErrRetriesExhausted` 且带最后一次的 code；修改前 Ack 与 Nack 不满足。
- 压测：`TASKQ_STRESS_ROUNDS=12 TASKQ_STRESS_BURNERS=8 GOMAXPROCS=2`，12 轮里 11 轮 15s 内领完；1 轮领到 275 个，没领到的
  25 个全部可见、attempt 0、没有一个已投递的行，排空阶段全部领到。没有观察到租约丢失。

## 2026-11-12 MySQL DSN 建议客户端插值

Tenuto 在三副本 MySQL 集群上的 CPU profile 里 `database/sql.ctxDriverPrepare` 占 8.6%：DSN 没有
`interpolateParams=true`，每条带参数的语句都是 prepare、execute、close 三步。TaskQ 的每任务语句（入队事务的
`UPDATE taskq_queue_info` 与 `INSERT taskq_tasks`、投递的 `UPDATE taskq_tasks`、ack level 推进）都带参数。

### 变更

- README「生产装配」写明建议的 DSN 参数 `parseTime=true&loc=UTC&interpolateParams=true` 及字符集要求；TaskQ 的表
  没有 JSON 列，`data`（LONGBLOB）在插值下以 `_binary'...'` 写入，行为不变。
- `store/gormstore` 的 MySQL 集成测试（`-tags integration`）的 DSN 带 `interpolateParams=true`，与生产连接一致。
- 每任务的语句没有合并：入队事务的 range CAS 与批量 INSERT、投递 UPDATE 各自承担 fencing，合并需要多语句或改
  CAS 语义，收益只是每批一次往返。

## 2026-11-12 数据库变慢时短期限 poll 领不到任务

Tenuto 的 `TestTaskQShortDeadlinePollsLoseNoDelivery`（MySQL，8 个消费者以 5–26ms 的期限反复 poll，300 个任务）单独运行
通过，与其他包并行、机器满载时 15s 内只领到 299 个。SQLite 上复现（`frontend/delivery_stress_test.go`，投递与归还的
UPDATE 前随机停顿至多 10ms）：一个分区上的任务一个都领不到，没领到的行全部可见、没有一个租约丢失；每个任务被反复
投递、归还上百次。

### 修复

- 投递作废的循环：同一分区的投递与归还在状态转换锁上串行，Frontend 的扫描 RPC 不随调用方取消（期限是 5s 宽限），
  owner 不知道调用方何时离开。数据库变慢时扫描排队拿锁，轮到它时调用方已经到期，租约到达 Frontend 后再以
  `undelivered` 归还，又是一次排队的 UPDATE；排队越长作废越多，分区陷入只投递、归还而没有交付的状态。
  `PollQueueRequest` 新增 `caller_timeout_ms`（Frontend 填 ctx 剩余的毫秒数），`PollQueue` 的扫描按它限时；
  `dispatchTask` 拿到锁后 ctx 已结束就不发出 UPDATE，行保持可见（`queue/task_runtime.go`、`matching/poll_queue.go`、
  `frontend/frontend.go`）。不带该字段的旧 Frontend 行为不变。
- 归还被取消：`returnTask` 的 `UnDispatchTask` 不再随调用方的 ctx 取消。归还 lease 的 RPC 只等 1s，归还方在锁上排队
  超过这个时间时 UPDATE 以 ctx 错误失败，任务留在 outstanding，而 Frontend 已经放弃这个 lease，任务要等 visibility
  timeout 才重新出现。这条路径在上面的复现里没有出现，是同一排队条件下的租约丢失。

### 测试

- `queue/late_poller_test.go`：poller 在锁上排队期间到期时不投递、下一次 poll 领到该行；归还方在锁上排队期间到期时归还
  照常完成。修复前分别以领到 `"late"` 与 `undispatch task 1: context deadline exceeded` 失败。
- `matching/caller_timeout_test.go`：扫描读到行时 `caller_timeout_ms` 已到期，应答为空、行原样留给下一次 poll；修复前
  应答带着该任务。
- `frontend/delivery_race_test.go` 的 `TestFrontend_PollsCarryCallerTimeout`：扫描与长轮询都带调用方剩余时间，无期限时为 0。
- `frontend/delivery_stress_test.go`（默认跳过，`TASKQ_STRESS=1` 运行）：20 轮、每轮 300 个任务全部在 15s 内领到；
  修复前第一轮只领到 151 个。失败信息区分「已投递但无人持有」与「可见但没被领到」。

## 2026-11-12 内存状态能证明没有可见行时不读库

Tenuto 的压测（3 个 matching 副本、闭环并发 10）里每秒约六千条 SELECT，大部分来自 poll：一次 `PollQueue` 长轮询对每个
分区先扫描一次、登记 waiter 时再读一次（4 个分区 8 条）；只要窗口里有一条未确认的任务，即使它已经投递出去、对谁都
不可见，读取照常发生。可见性扫描每秒对每个分区开一个事务读一次库。

### 变更

- 窗口记账（`queue/delivery_state.go`）：待读窗口里的每个 ID 都在 outstanding、respooling、acked 之一时窗口里没有可见行，
  poll、waiter 登记与写入后的 sync match 不读库。
- `PollQueue` 扫描每个分区前记下可见性序号（新增 `PhysicalQueue.PollMark`、`RegisterWaiterAfterScan`），之后没有行变为
  可见时登记 waiter 不再读库；新行落库、租约归还、respool 失败、可见性扫描放出行都让序号加一，扫描与登记之间到达的行
  由登记补读。
- 放回可见状态的 UPDATE 报错时任务回到 outstanding，记为 uncertain（UPDATE 可能已提交），窗口记账把它算作未知、照常读库。
- 同一分区的读库不串行：poll 的期限只有几毫秒到一秒，排在另一次读库之后的 poll 拿到读取机会时期限已到，读取以 ctx 错误
  结束；poll 持续到达时分区上的任务全部领不到（Tenuto 的 `TestTaskQShortDeadlinePollsLoseNoDelivery` 在 MySQL 上 300
  个只领到 202 个）。并发 poller 读到同一行时只有一个投递成功，其余的再读一次，与此前相同。
- 可见性扫描在窗口里没有未知行、也没有投递接近超时时跳过 `ResetTimedOutTasks`。
- 分区锁成员行（`taskq_partition_lock_members`）按自己的节拍写库：dbleader 按锁的续约心跳（1s）刷新成员行、清理过期成员，
  每个分区每秒一条 INSERT、一条 DELETE；成员行只供观测，判活阈值 15s。`matching/member_throttle.go` 改为每 5s 刷新、每 15s
  清理，行在阈值内保持活跃，还容忍两次刷新失败；锁的获取、续约与释放不变。12 个分区的空闲写入从约 36 条/秒降到约 15 条/秒。
- 行为不变：投递次序、at-least-once、fencing、ack/nack/respool 语义与超时重投都与此前相同；定向行的 routing deadline
  回落仍由每秒一次的可见性扫描交给已登记的 waiter。

### 测试

- `queue/read_budget_test.go`：每行都已投递或确认时 poll、投递尝试与可见性扫描都不读库，新行照常唤醒 waiter；扫描之后
  没有变化时登记不重读、有新行时补读并投递、别的分区实例的 mark 不跳过读取；投递接近超时时扫描照常读库并 respool。
- `matching/poll_read_budget_test.go`（SQLite 上的真实 SQL）：4 个分区的行都在投递中时一次 200ms 长轮询读任务表 0 次
  （此前 8 次），分区里只有别的 routing key 的行时读 4 次（此前 8 次）。
- 既有并发测试 `TestPhysicalQueue_{Nack,VisibilityReset}TransitionPreventsConcurrentRedispatch` 加一条不匹配的定向行，
  让 poll 仍然读库、竞争照常发生。
- `matching/member_throttle_test.go`：16 次心跳刷新 4 次、清理 2 次，不同的锁各自计时，写入失败的心跳下一次照常写。
- `queue/read_budget_test.go` 的 `TestPhysicalQueue_PollDoesNotQueueBehindAnotherPollsRead`（一次读库进行中时，另一个 200ms
  期限的 poll 在期限内领到任务；读取串行时以 `context deadline exceeded` 失败）与
  `TestPhysicalQueue_ReturnCommittedDespiteErrorStaysPollable`（归还的 UPDATE 已提交而驱动报错，任务仍可读；不记 uncertain
  时读不到）。

## 2026-11-12 调用方离开时在途的 lease 不再隐身；写入换 owner

Tenuto 的无故障压测（3 个 matching 副本、Workflow Task 长轮询每秒以新期限重新 poll）里 8 个任务已入队却没有被
任何消费者领到，60s visibility timeout 之前由 Tenuto 的兜底补投；故障注入里 owner 被杀后约 250 次写入以
`frontend: enqueue: max retries exceeded` 失败。

### 修复

- 在途 lease 丢失：owner 在应答前检查 ctx，检查通过之后、应答到达之前调用方的期限到期或取消 RPC，gRPC 丢掉应答，
  lease 在 owner 那里已是已投递，等 visibility timeout 才重新出现。owner 的期限按收到请求的时刻计算，比调用方
  晚一个单程延迟；waiter 按 FIFO 取任务，最先拿到任务的正是等得最久、最接近期限的 waiter。Frontend 的 poll RPC
  改为不随调用方 ctx 取消（`frontend/frontend.go`）：长轮询的 `PollTimeoutMs` 不超过 ctx 的剩余时间，由 owner
  按时结束；已有 owner 胜出或 ctx 被取消时，用新的 `CancelPoll` RPC 请 owner 结束轮询并原地归还已领取的 lease
  （`PollQueueRequest.poll_id`，`matching/poll_queue.go` 的 `pollRegistry`）；读回的 lease 已无人要时立即以
  `undelivered` 归还。竞速败者在后台归还，胜者不再等 2ms 的收集窗口。
- `DispatchTask` 不随 poll 的 ctx 取消（`queue/task_runtime.go`）：MySQL 驱动可能在 UPDATE 已提交之后才报告取消，
  此时行已隐藏而内存不知道这次投递（日志 `queue tryPoll failed … dispatch task N: context canceled`）。调用方已
  离开时的读取取消不再记 ERROR。
- 写入换 owner：`EnqueueWithOptions` 在同一个分区上重试 3 次，owner 宕机、成员表尚未剔除它期间全部失败。任务可以
  写进任一可写分区（`RoutingKey` 定向由消费侧按 key 过滤，与分区无关），失败的 owner 在本次调用内不再选择，重试
  换到其他 owner 的分区；只剩失败过的 owner 时退避后重新解析路由。错误信息带上最后一次失败的原因。

### 测试

- `frontend`：`TestFrontend_LeaseIssuedAfterCallerDeadlineIsReturned`、`TestFrontend_LeaseIssuedWhileCallerCancelsIsReturned`
  （owner 在调用方离开后签发 lease，lease 必须以 undelivered 归还）、`TestFrontend_EnqueueFailsOverToAnotherOwner`；
  修复前三项都失败。`TestFrontend_MultipleOwnersReturnSimultaneousLoser` 改为等待后台归还。
- `queue`：`TestPhysicalQueue_PollerCancelDuringDispatchKeepsTaskDeliverable`（驱动在提交后报告取消），修复前任务隐身。
- `matching`：`CancelPoll` 结束等待中的轮询、先于 `PollQueue` 到达的墓碑、被结束的轮询原地归还 lease。

## 2026-11-12 respool 的老行与新行同事务删除

Tenuto 的多副本故障注入里，一条被消费方反复 `Nack` 的任务在 `taskq_tasks` 里变成 88 份。respool 写入新行后老行仍以
`dispatched_at` 非空留在库里，只在 owner 的内存里记为已确认，等 GC 把 `ackLevel` 推过它才删除。分区易主（锁续约
超时）时新 owner 从库里的 `ack_level` 开始，没有这份内存：`ResetTimedOutTasks` 把这些老行当作超时未确认的投递
重新放出，每条老行与它的新行各投递一次。反复 `Nack` 的任务每 respool 一次留下一条老行，每次易主都按老行数翻倍。

### 修复

- `TaskRow.RespoolOf`：respool 重写的行带上老行的 `taskID`；`CreateTasksAndAdvanceRange` 在写入新行、推进 range 的
  同一事务里删除老行（`queue/writer.go`、`store/gormstore/store.go`）。
- 新 `TaskStore.MinTaskIDAfter`：返回 `ackLevel` 之上最小的现存 `taskID`。GC 每轮先让 `ackLevel` 越过这之前（且不超过
  `maxReadLevel`）在库里已没有行的 ID，本进程仍在投递、重写或待重投的任务挡住推进（`queue/gc.go`、
  `queue/task_runtime.go`、`queue/delivery_state.go`）。接管分区的进程由此越过老 owner 删除的老行。
- 已确认（`Ack`）但 `ackLevel` 尚未落库的行在易主后仍会重投一次：确认只在内存里，这是 at-least-once 的既有语义，
  不在本次范围内；`MaxAttempts` 耗尽丢弃的任务同样保留老行。

### 测试

- `queue`：`TestPhysicalQueue_TakeoverDoesNotRedeliverRespooledTask`（respool 后不落库 `ackLevel` 即换 owner：只投递
  新行一次，持久化 `ackLevel` 越过已删除的老行）。修复前投递两次；只删除老行而不越过空洞时 `ackLevel` 停在 0。
- `store/gormstore`：`TestSQLiteStoreRespoolRetiresOldRowAtomically`（fence 失败时老行保留，成功时只剩新行，
  `MinTaskIDAfter` 的边界）；`integration` 标签的 MySQL 测试补充同一断言。

## 2026-08-04 为 `GetActiveMembers` 补索引

SQL 审查用 EXPLAIN ANALYZE 实测发现服务发现的高频查询走全表扫描。

`MembershipStore.GetActiveMembers`（`membership.go:90`）的条件是
`WHERE heartbeat_at >= ? AND expires_at > ?` —— **不带 `service_name`**，
而既有 `idx_membership_active (service_name, heartbeat_at, expires_at)`
的前缀列正是 `service_name`，因此用不上；`idx_membership_expires
(expires_at)` 单列只覆盖一半条件。实测 5000 行的表扫满 5000 行才返回
128 行，随实例数线性劣化。

新增 `idx_membership_heartbeat (heartbeat_at, expires_at)` 覆盖该查询的
两个范围条件。审查实测扫描行数从 5000 降到 271。

存量库（本仓无 migration 机制）请手工执行：

```sql
ALTER TABLE `taskq_membership_members`
  ADD INDEX `idx_membership_heartbeat` (`heartbeat_at`, `expires_at`);
```

`idx_membership_active` 暂予保留：审查实测它从未被优化器选中，但删除属于
独立的清理决策，需确认无其他查询依赖后再做，本次不动。

## 2026-08-04 新增 `schema.sql` 建库脚本

### 新增

`store/gormstore/schema.sql`：6 张表（`taskq_queue_info`、`taskq_tasks`、
`taskq_partition_config`、`taskq_partition_lock`、`taskq_partition_lock_members`、
`taskq_membership_members`）的完整 `CREATE TABLE` 语句，供生产受控建库使用。

此前仓库没有任何 SQL 文件，建表只能靠 `AutoMigrate`，生产环境无法把 schema 变更纳入
受控发布流程。

**与 `AutoMigrate` 的关系是并存而非替代**：测试与示例继续走 `Config{AutoMigrate: true}`，
生产建议 `AutoMigrate: false` 并由 DBA 执行脚本。

脚本内容对真实 MySQL 8 跑 `AutoMigrate` 后 `SHOW CREATE TABLE` 导出，与 `AutoMigrate`
建出的 DDL 逐列逐索引一致（含索引名），故按脚本建库后再跑 `AutoMigrate` 不会补出
重复索引。三张可配表用默认表名，经 `Config` 改名时需同步修改脚本。

### 测试

新增 `store/gormstore/schema_guard_test.go`：用 GORM `schema.Parse` 反射模型列，
与解析 `schema.sql` 得到的列做**表级 + 列级双向比对**，任一方向漂移即失败。
不依赖数据库，随默认 `go test` 运行。

## 2026-08-03 表名统一加 `taskq_` 前缀

### 破坏性变更

TaskQ 的三张表加上 `taskq_` 前缀，与已有的 `taskq_partition_lock` /
`taskq_partition_lock_members` / `taskq_membership_members` 命名对齐，避免与宿主库中的
同名表（尤其是极易撞名的 `tasks`）冲突。

| 旧表名 | 新表名 |
| --- | --- |
| `queue_info` | `taskq_queue_info` |
| `partition_config` | `taskq_partition_config` |
| `tasks` | `taskq_tasks` |

`taskq_partition_lock`、`taskq_partition_lock_members`、`taskq_membership_members`
三张表本就带前缀，**未改动**；`gormstore.Config` 的 `LockTable` / `MemberTable` /
`MembershipTable` 仍可配，默认值不变。

### 升级步骤

TaskQ 没有内置 migration 机制（建表走 GORM `AutoMigrate`），存量库需**手工执行**改名。
停写后执行：

```sql
RENAME TABLE
  `queue_info`       TO `taskq_queue_info`,
  `partition_config` TO `taskq_partition_config`,
  `tasks`            TO `taskq_tasks`;
```

注意事项：

- `RENAME TABLE` 会保留数据、索引与自增值，是原子操作，但**不向后兼容**：旧版本进程连上
  改名后的库会因找不到 `tasks` 等表而失败。请先停掉全部 TaskQ 进程再改名，避免新旧版本
  混跑。
- 若依赖 `AutoMigrate`，**不要**跳过改名直接启动新版本 —— 那会建出一套空的
  `taskq_*` 表，旧数据留在原表里成为孤儿。
- 回滚即反向 `RENAME TABLE`。

## 2026-08-02

修复 matching 层「reconcile 持写锁跨阻塞式关停冻结全节点」的 HIGH 级缺陷，并为
「ackLevel 长期停滞导致 GC 停摆」补上可观测性。

### 修复

- **reconcile 持 `pm.mu` 写锁跨分区关停，冻结整个节点并触发重复投递**：
  `partitionManager.reconcile` 原在写锁内逐个 `handle.close()`，而 `close()` 会同步执行
  `manager.Offline()`（DB `Release`，dbleader 侧 2s 超时）再 `manager.Stop()`（排空分区
  goroutine）。ring 重排时若有 N 个分区待卸载且恰逢 DB 抖动，写锁被持有约 N×2s，期间所有
  `AddTask` / `PollTask` / `AckTask` 阻塞在 `pm.mu.RLock()` 上 → 整节点冻结 → `AckTask`
  超时 → 任务被判未确认而**重复投递**。修复为「锁内收集待关 handle 并从 map 摘除、锁外并发
  close」，与同文件既有的 `unloadPartition` 对齐。摘除后并发 `getOrLoadPartition` 重建的是
  另一个 handle 实例，因此不会误关新建句柄。（`matching/partition_mgr.go`）
- **`partitionManager.close()` 同形问题**：整体关停同样持锁串行。改为锁内摘除、锁外用
  `WaitGroup` 并发关闭，保留「返回前全部分区已关完」的关停语义，但不再让关停期间的 RPC 堵在
  `pm.mu` 上。（`matching/partition_mgr.go`）

### 新增

- **ackLevel 停滞可观测性**：`ackLevel` 被一条长期无人消费的任务钉住时，GC 无法回收任何行
  （GC 只删 `task_id <= ackLevel`），`tasks` 表无界增长，缩容 drain 判定
  （`ack_level == next_task_id-1`）也永不满足 —— 此前该状态**完全静默**。现由 GC 侧检测水位
  停滞超过 1 分钟后告警一次，报告挡路任务的 `task_id`、所处状态
  （`outstanding` / `respooling` / `redelivery` / `unconsumed`）、`routing_key` 与滞留时长。
  （`queue/gc.go`、`queue/delivery_state.go`）

  **未改变投递语义**：定位后确认「redelivery 项钉住 ackLevel」并非根因 —— 一条带 routing key
  且从未被任何 poller 取走的任务同样把水位钉死（此时 `redelivery` 为空），因此丢弃或重写
  redelivery 项并不能解除钉住，反而会破坏 F3 铁律（新行未落库前绝不 ack 老行）。零值
  `RoutingDeadline` 表示**永久**按 routing key 定向是既有设计（见 README），未订阅该 key 属于
  使用方配置问题，正解是设置 `RoutingDeadline` 使其到期回落为普通任务。

### 测试

- `matching/reconcile_unload_blocking_test.go`：注入慢 `Release` 的 LockStore 复现 DB 抖动，
  断言 reconcile 卸载 6 个慢分区期间并发 RPC 不被 `pm.mu` 长时间阻塞（修复前实测阻塞
  1.66s，修复后 375ns），并断言 `close()` 并发关停且返回前全部分区已关闭。
- `queue/ack_level_stall_test.go`：断言 redelivery 滞留项、从未被消费的 keyed 任务都能被
  定位到，正常推进时不误报，以及 GC 停滞检测仅在超过阈值后告警一次。

## [Unreleased] — 2026-07-23

引入 **respool 投递重试机制**：任务投递失败时以新 `taskID` 重写一条新任务再确认老行，
解除单条反复失败任务对 `ackLevel` 的永久冻结。机制对齐 Temporal matching 层的
`respoolTaskAfterError`。

### 新增

- **respool 机制**：`Nack` / 可见性超时不再原地放回，而是以更高的 `taskID` 重写任务并
  `attempt+1`，老行在新行落库后才 ack。`ackLevel` 不再被单条毒丸任务钉死，`acked` 内存与
  `tasks` 表持续 GC。（`queue/task_runtime.go`、`queue/delivery_state.go`、`queue/writer.go`）
- **`tasks.attempt` 列**：持久化每条任务的投递失败次数（首次写入为 0），进程重启 / 分区
  易主后计数不丢。（`queue/store.go`、`store/gormstore/store.go`）
- **`matching.Config.MaxAttempts`**：单任务投递次数上限。**默认 `0` 表示不限次数**；设为
  正数才启用上限，超过后丢弃任务并记录一条 `error` 日志。（`matching/matching.go`，经
  `partition_mgr.go` 贯通到 `queue.NewPhysicalQueue`）
- **`PhysicalQueue.ReturnLease`** 与 gRPC `NackTaskRequest.undelivered` 字段：用于归还
  “从未交付给消费者”的 lease（多分区 poll 竞速败者、调用方取消），**原地退回、不消耗
  attempt**。（`queue/physical_queue.go`、`matching/matching.proto`、`matching/server.go`）
- `deliveryState.respooling` 状态集，与 `redelivery` 一样阻止 `ackLevel` 推进，直到新行落库。
- 生产迁移 SQL：`ALTER TABLE tasks ADD COLUMN attempt`（MySQL / SQLite，见 README 生产装配章节）。

### 变更 / 行为变化

> ⚠️ 相对上一版本，以下为**破坏性行为变化**，升级前请确认：

- **默认不再丢弃任务**：`MaxAttempts` 默认 `0`（不限）。毒丸任务的推荐处理方式是消费者
  **自行持久化后回 `Ack`**（而非 `Nack`），TaskQ 作为运输层不主动删除数据。
- **`Nack` 返回后任务不再立即可 poll**：新行由 writer 异步落库，需等下一轮批量 flush。
- **同分区消费顺序进一步弱化**：respool 把重试任务排到队尾（新 `taskID`）。TaskQ 本就不
  保证跨分区顺序。
- **老 token 错误码变化**：老 attempt 的 token 在其 delivery 退役后，`Ack` / `Nack` 返回从
  `ErrStaleToken` 变为 `ErrTaskNotOutstanding`。
- gRPC `NackTask` 新增 `undelivered` 字段（字段号 4）。向后兼容：旧节点忽略该字段、退化为
  旧行为，滚动升级安全。

### 修复

- **内部归还租约被误计 attempt 导致静默丢数据**：`Nack` 原为零成本原地退回，matching 与
  frontend 都将其用作“归还未使用 lease”的内部原语。respool 落地后每次归还都 `attempt+1`
  并重写新行，导致任务输掉若干次 poll 竞速后被静默删除。修复为内部归还统一走
  `ReturnLease` / `undelivered=true`，不消耗 attempt。（`matching/poll_queue.go`、
  `matching/server.go`、`frontend/frontend.go`）
- **可见性超时路径在锁内无上限逐条 DB 往返挂住分区**：批量超时时 `resetTimedOutTasks` 持
  `transitionMu` 做 N 次 `DispatchTask`。修复为单轮扫描封顶 500 条、下轮续扫
  （`VisibilityResetOptions.MaxReset`）。（`queue/task_runtime.go`、`store/gormstore/store.go`）
- **`close()` 与 respool 投递的检查-发送竞态**：可能导致 `respooling` 条目永不结算、
  `ackLevel` 卡死。修复为 respool 生产者纳入 `senders` 屏障，与 `enqueue` 对齐。
  （`queue/writer.go`）

### 测试

- 新增 `queue/respool_test.go`（T3–T10）、`queue/return_lease_test.go`，覆盖 respool 解冻
  ackLevel、attempt 保真、写失败可恢复、writer goroutine 内 nack 不死锁、channel 满降级、
  内部归还不计 attempt 等。
- `queue/delivery_state_test.go` 新增 respooling 阻塞 / 推进用例（T1/T2）。
- `store/gormstore/store_test.go` 新增 attempt 列往返（T11）。
- `matching/matching_test.go` 新增 `undelivered` 分派用例与「默认不限次数」回归。

### 文档

- README.md / README.html 补充 respool 语义、`attempt` 列、`MaxAttempts` 说明、状态机
  （新增 `respooling`）、行为变化，并明确 Frontend 为链接进 worker 的 **SDK**（非独立服务）。
