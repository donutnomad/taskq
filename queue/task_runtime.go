package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

type taskRuntime struct {
	pq             *PhysicalQueue
	state          *deliveryState
	transitionMu   sync.Mutex
	nextDeliveryID int64
	// polling 是正在读库或等待投递的 poll 个数，决定一次读几行，见 tryGetTask。
	polling atomic.Int64
	// rowBytes 是最近一次读到的行里最大的任务数据，还没有读到过时为 0，见 pollReadRows。
	rowBytes atomic.Int64
	// deliveryRequested 容量为 1，见 requestDelivery。
	deliveryRequested chan struct{}
	// maxAttempts 为投递次数上限，0 表示不限次数。
	maxAttempts int
}

func newTaskRuntime(pq *PhysicalQueue, ackLevel int64, maxAttempts int) *taskRuntime {
	return &taskRuntime{
		pq:          pq,
		state:       newDeliveryState(ackLevel),
		maxAttempts: maxAttempts,

		deliveryRequested: make(chan struct{}, 1),
	}
}

func (rt *taskRuntime) setMaxReadLevel(level int64) {
	rt.state.setMaxReadLevel(level)
}

func (rt *taskRuntime) tryGetTask(ctx context.Context, opts PollOptions) (*TaskRow, string, bool, error) {
	rt.polling.Add(1)
	defer rt.polling.Add(-1)
	// 上一轮读到的行都由本进程占用，skipped 是其中最大的 ID；没有上一轮时为 0。
	var skipped int64
	for {
		fallbackAt := time.Now().UTC()
		minTaskID, maxTaskID, ok := rt.state.nextReadWindow()
		if !ok {
			return nil, "", false, nil
		}

		// 并行读库的 poll 读到的都是最小的几行。各读一行时每轮只有一个 poll 领到任务，其余的全部重读，每次投递的
		// 读库次数等于 poll 个数；读到 poll 个数那么多行，抢输的 poll 就能接着取后面的行。
		tasks, err := rt.pq.store.GetTasksWithOptions(
			ctx,
			rt.pq.queueName,
			rt.pq.partitionID,
			minTaskID,
			maxTaskID,
			rt.pollReadRows(),
			TaskQueryOptions{AcceptedRoutingKeys: opts.AcceptedRoutingKeys, RoutingFallbackAt: fallbackAt},
		)
		if err != nil {
			return nil, "", false, fmt.Errorf("get tasks: %w", err)
		}
		if len(tasks) == 0 {
			return nil, "", false, nil
		}

		var rowBytes int
		for _, task := range tasks {
			rowBytes = max(rowBytes, len(task.Data))
		}
		rt.rowBytes.Store(int64(max(rowBytes, 1)))
		for _, task := range tasks {
			row, token, err := rt.dispatchTask(ctx, task, task.TaskID <= skipped)
			if errors.Is(err, errClaimedLocally) || errors.Is(err, ErrTaskNotFound) {
				continue
			}
			if err != nil {
				return nil, "", false, err
			}
			return row, token, true, nil
		}
		skipped = tasks[len(tasks)-1].TaskID
	}
}

const (
	maxPollReadRows = 10
	// maxPollReadBytes 限制一次 poll 读取的任务数据：单个任务可能有几 MiB，每个 poll 都读多行会占用大量内存。
	maxPollReadBytes = 256 << 10
)

// pollReadRows 是一次 poll 读取的行数：正在进行的 poll 个数，按最近读到的任务大小估计不超过 maxPollReadBytes，至少一行。
// 还不知道任务大小时读一行。
func (rt *taskRuntime) pollReadRows() int {
	rowBytes := rt.rowBytes.Load()
	if rowBytes == 0 {
		return 1
	}
	return int(max(min(rt.polling.Load(), maxPollReadRows, maxPollReadBytes/rowBytes), 1))
}

// errClaimedLocally 表示读到的行已由本进程占用，没有发投递 UPDATE；调用方取下一行，取完则重新读库。
var errClaimedLocally = errors.New("task is claimed by this process")

// dispatchTask 把读到的行投递出去。reread 表示这一行上一轮已因 errClaimedLocally 跳过、重新读库后仍然可见。
func (rt *taskRuntime) dispatchTask(ctx context.Context, row *TaskRow, reread bool) (*TaskRow, string, error) {
	rt.transitionMu.Lock()
	defer rt.transitionMu.Unlock()

	// 排在别的状态转换之后拿到锁时 poller 可能已经离开：不再投递，行保持可见。否则租约注定作废，还要再花一次
	// 归还的 UPDATE；数据库变慢时这类作废的投递与归还排满这把锁，后来的 poll 也错过期限，分区上的任务一个都领不到。
	if err := ctx.Err(); err != nil {
		return nil, "", fmt.Errorf("dispatch task %d: %w", row.TaskID, err)
	}
	// 多个 poller 读到同一行时只有第一个能投递它，其余的 UPDATE 必然命中 0 行。它们在锁内各花一次往返：数据库停滞
	// 几秒、积压与 poller 攒起来之后，每次投递要付出 poller 个数次往返，分区再也追不上到达速度。这里按内存状态跳过。
	// 占用发生在重新读库之前，重读仍看到这一行说明它在库里确实可见（放回它的 UPDATE 已提交却报错），照常投递。
	if !reread && rt.state.claimedLocally(row.TaskID) {
		return nil, "", errClaimedLocally
	}
	// 截到毫秒：库里的 dispatched_at 是 DATETIME(3)，结果不确定的投递要按这个值条件撤回。
	dispatchAt := time.Now().Truncate(time.Millisecond)
	// 不随 poll 的 ctx 取消：取消可能在 UPDATE 已提交后才被驱动报告，此时行在库里已隐藏而内存不知道
	// 这次投递，任务要等可见性超时才重新出现。投递完成后由调用方按 ctx 决定交付还是归还租约。
	if err := rt.pq.store.DispatchTask(
		context.WithoutCancel(ctx),
		rt.pq.queueName,
		rt.pq.partitionID,
		row.TaskID,
		dispatchAt,
	); err != nil {
		if !errors.Is(err, ErrTaskNotFound) {
			// UPDATE 可能已提交（驱动在提交后才报告断连）：行已隐藏而本进程不知道这次投递。记下它，由下一次
			// 可见性扫描按 dispatched_at 条件撤回，不等可见性超时。
			rt.state.markUndispatchPending(row.TaskID, dispatchAt)
		}
		return nil, "", fmt.Errorf("dispatch task %d: %w", row.TaskID, err)
	}

	row.DispatchedAt = &dispatchAt
	rt.nextDeliveryID++
	deliveryID := rt.nextDeliveryID
	rt.state.markDispatched(row, dispatchAt, deliveryID)
	return row, formatToken(rt.pq.queueName, rt.pq.partitionID, row.TaskID, rt.pq.ownershipEpoch, deliveryID), nil
}

func (rt *taskRuntime) ack(taskID, deliveryID int64) error {
	rt.transitionMu.Lock()
	defer rt.transitionMu.Unlock()
	return rt.state.ack(taskID, deliveryID)
}

// nack 处理消费方拒绝：以新 taskID 重写任务，让 ackLevel 不被反复失败的任务钉死。
// 老行保持 dispatched_at 非空，对 poller 天然不可见，因此这里不调用 UnDispatchTask。
func (rt *taskRuntime) nack(ctx context.Context, taskID, deliveryID int64) error {
	rt.transitionMu.Lock()
	defer rt.transitionMu.Unlock()

	ot, err := rt.state.beginRespool(taskID, deliveryID)
	if err != nil {
		return err
	}
	if rt.tryRespoolLocked(taskID, ot) {
		return nil
	}
	return rt.degradeToRedeliveryLocked(ctx, taskID, ot)
}

// degradeToRedeliveryLocked 让 respooling 中的老行重新对 poller 可见并落回 redelivery，
// 即 respool 之前既有的原地重投递路径。调用方必须持有 transitionMu。
func (rt *taskRuntime) degradeToRedeliveryLocked(ctx context.Context, taskID int64, ot *outstandingTask) error {
	if err := rt.pq.store.UnDispatchTask(ctx, rt.pq.queueName, rt.pq.partitionID, taskID); err != nil {
		rt.state.restoreOutstanding(taskID, ot)
		return fmt.Errorf("undispatch task %d: %w", taskID, err)
	}
	rt.state.abortRespool(taskID)
	return nil
}

// returnTask 把任务原地放回可投递状态，不消耗 attempt，也不重写新行。
// 仅用于任务从未交付给消费者的瞬时错误：waiter 在投递瞬间消失，或
// 上层归还未使用的租约（见 PhysicalQueue.ReturnLease）。
func (rt *taskRuntime) returnTask(ctx context.Context, taskID, deliveryID int64) error {
	rt.transitionMu.Lock()
	defer rt.transitionMu.Unlock()

	ot, err := rt.state.beginNack(taskID, deliveryID)
	if err != nil {
		return err
	}

	// 不随调用方的 ctx 取消：归还方排队拿锁期间可能已经到期（归还租约的 RPC 只等 1s），取消掉的 UPDATE 让任务
	// 留在 outstanding，而唯一持有租约的一方已经放弃它，任务要等可见性超时才重新出现。
	if err := rt.pq.store.UnDispatchTask(context.WithoutCancel(ctx), rt.pq.queueName, rt.pq.partitionID, taskID); err != nil {
		rt.state.restoreOutstanding(taskID, ot)
		return fmt.Errorf("undispatch task %d: %w", taskID, err)
	}

	rt.state.finishNack(ot)
	return nil
}

// tryRespoolLocked 以更高的 taskID 重写任务，调用方必须持有 transitionMu 且任务已在
// respooling 中。返回 false 表示重写请求投递不出去，需要调用方降级为原地 redelivery。
func (rt *taskRuntime) tryRespoolLocked(taskID int64, ot *outstandingTask) bool {
	attempt := ot.row.Attempt + 1
	if rt.maxAttempts > 0 && attempt >= rt.maxAttempts {
		slog.Error("queue dropping task after exhausting delivery attempts",
			"queue", rt.pq.queueName, "partition_id", rt.pq.partitionID,
			"task_id", taskID, "attempts", attempt, "max_attempts", rt.maxAttempts)
		rt.state.finishRespool(taskID)
		return true
	}

	next := &TaskRow{
		QueueName:       ot.row.QueueName,
		PartitionID:     ot.row.PartitionID,
		RoutingKey:      ot.row.RoutingKey,
		RoutingDeadline: ot.row.RoutingDeadline,
		Data:            ot.row.Data,
		Attempt:         attempt,
		CreatedAt:       ot.row.CreatedAt,
	}
	// 必须是非阻塞投递：本方法持有 transitionMu，等待 writer 会挡住整个分区。
	return rt.pq.writer.tryEnqueueRespool(next, taskID)
}

// visibilityResetScanLimit 限制单轮可见性扫描重置并 respool 的任务条数。
// resetTimedOutTasks 全程持有 transitionMu，且循环内对每条超时任务各做一次
// DispatchTask（重新隐藏老行）的独立 DB 往返；消费者集群批量崩溃时超时任务可达
// 数万条，无上限会把整个分区（所有 poll、writer goroutine、进而所有阻塞在
// writer 上的 AddTask）挡住数秒。可见性扫描是每秒一次的周期任务，单轮封顶 +
// 下轮继续即可排空积压，同时把单轮锁持有时间限制在亚秒级。取值与 store 的
// visibilityResetBatch 对齐，使一轮扫描至多触发一条批量重置 UPDATE。
const visibilityResetScanLimit = 500

// visibilityClockSlack 是判断「内存里没有超时投递」时留出的余量：库里的 dispatched_at 只有毫秒精度，
// 余量让扫描宁可早一轮读库，也不会漏掉库里已经算作超时的投递。
const visibilityClockSlack = time.Second

func (rt *taskRuntime) resetTimedOutTasks(ctx context.Context, visTimeout time.Duration) error {
	rt.transitionMu.Lock()
	defer rt.transitionMu.Unlock()

	if pending := rt.state.takeUndispatchPending(); len(pending) > 0 {
		returned, err := rt.pq.store.UnDispatchTasksIfDispatchedAt(ctx, rt.pq.queueName, rt.pq.partitionID, pending)
		if err != nil {
			// 下一次扫描再试；本轮的超时重置照常进行。
			rt.state.restoreUndispatchPending(pending)
			slog.Error("queue failed to return uncertain dispatches", "queue", rt.pq.queueName, "partition_id", rt.pq.partitionID, "tasks", len(pending), "err", err)
		} else if len(returned) > 0 {
			rt.state.markVisible()
		}
	}

	if !rt.state.mayHaveTimedOut(time.Now(), visTimeout, visibilityClockSlack) {
		// 窗口里每一行都由本进程投递或确认，且没有投递早于超时线：扫描不会重置任何行。
		return nil
	}

	taskIDs, err := rt.pq.store.ResetTimedOutTasks(
		ctx,
		rt.pq.queueName,
		rt.pq.partitionID,
		VisibilityResetOptions{
			AckLevel:          rt.state.ackLevelValue(),
			VisibilityTimeout: visTimeout,
			AcknowledgedIDs:   rt.state.resetExclusionIDs(),
			MaxReset:          visibilityResetScanLimit,
		},
	)
	if err != nil {
		// 重置可能已经提交：超时的投递按可见性不确定处理，poll 照常读库。
		rt.state.markTimedOutUncertain(time.Now(), visTimeout, visibilityClockSlack)
		return err
	}
	if len(taskIDs) > 0 {
		// 本进程不认识的行已原地变为可见；认识的行在下面重新隐藏或落回 redelivery。
		rt.state.markVisible()
	}
	for _, taskID := range taskIDs {
		ot, ok := rt.state.moveToRespooling(taskID)
		if !ok {
			// 本进程不认识该投递（例如重启后重新接管），保持既有的原地重投递语义。
			continue
		}
		// 重置已经把老行放回可见状态，respool 前必须重新隐藏它，
		// 否则老行与重写出的新行会被同时投递，超时一次就翻倍一次。
		if err := rt.pq.store.DispatchTask(ctx, rt.pq.queueName, rt.pq.partitionID, taskID, time.Now()); err != nil {
			slog.Error("queue failed to hide timed out task before respool", "queue", rt.pq.queueName, "partition_id", rt.pq.partitionID, "task_id", taskID, "err", err)
			rt.state.abortRespool(taskID)
			continue
		}
		if rt.tryRespoolLocked(taskID, ot) {
			continue
		}
		if err := rt.degradeToRedeliveryLocked(ctx, taskID, ot); err != nil {
			slog.Error("queue failed to return timed out task after respool was rejected", "queue", rt.pq.queueName, "partition_id", rt.pq.partitionID, "task_id", taskID, "err", err)
		}
	}
	return nil
}

// skipRetiredTasks 让 ackLevel 越过已被 respool 删除的老行。本进程 respool 的老行在 finishRespool 时
// 已记为 acked；接管分区的新进程没有这份内存，只能从库里看出这些 ID 没有行：ackLevel 之上最小的现存
// task_id 之前的 ID（不超过已落库的 maxReadLevel）都已删除。
func (rt *taskRuntime) skipRetiredTasks(ctx context.Context) error {
	ackLevel, maxReadLevel := rt.state.ackLevelValue(), rt.state.maxReadLevelValue()
	if ackLevel >= maxReadLevel {
		return nil
	}
	minTaskID, found, err := rt.pq.store.MinTaskIDAfter(ctx, rt.pq.queueName, rt.pq.partitionID, ackLevel)
	if err != nil {
		return err
	}
	upTo := maxReadLevel
	if found {
		upTo = min(minTaskID-1, maxReadLevel)
	}
	if upTo > ackLevel {
		rt.state.skipAbsent(upTo)
	}
	return nil
}

func (rt *taskRuntime) ackLevel() int64 {
	return rt.state.ackLevelValue()
}

// requestDelivery 让 runDelivery 给等待者投递一轮。正在进行的一轮可能已经读过库，所以信号留到下一轮；多个信号合并成一轮。
func (rt *taskRuntime) requestDelivery() {
	select {
	case rt.deliveryRequested <- struct{}{}:
	default:
	}
}

// runDelivery 是本分区唯一给等待者投递的循环，运行到 ctx 结束。登记等待者的 poll、归还租约的调用方和 writer 只发信号：
// 投递要排队读库，由它们各自投递时，poll 过了期限还停在这里，writer 停住则让写入方一起等。
func (rt *taskRuntime) runDelivery(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-rt.deliveryRequested:
			rt.deliverToWaiters(ctx)
		}
	}
}

func (rt *taskRuntime) deliverToWaiters(ctx context.Context) {
	for {
		opts, hasWaiters := rt.pq.waiters.pollOptions()
		if !hasWaiters {
			return
		}
		row, token, ok, err := rt.tryGetTask(ctx, opts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("queue failed to fetch task for waiter delivery", "queue", rt.pq.queueName, "partition_id", rt.pq.partitionID, "err", err)
			return
		}
		if !ok {
			return
		}

		if !rt.pq.waiters.deliver(PollResult{Row: row, Token: token}) {
			parsed, parseErr := ParseTaskToken(token)
			if parseErr != nil {
				slog.Error("queue failed to parse internally generated task token", "queue", rt.pq.queueName, "partition_id", rt.pq.partitionID, "task_id", row.TaskID, "err", parseErr)
				return
			}
			if err := rt.returnTask(ctx, row.TaskID, parsed.DeliveryID); err != nil {
				slog.Error("queue failed to return task after waiter disappeared", "queue", rt.pq.queueName, "partition_id", rt.pq.partitionID, "task_id", row.TaskID, "err", err)
			}
			return
		}
	}
}
