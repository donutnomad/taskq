package queue

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// ============================================
// 本进程已占用的行：poll 不再为它发投递 UPDATE，也不会因为内存与库不一致而空转
// ============================================
// - Happy Path: 多个 poll 读到同样的几行，每行只有一条 UPDATE，抢输的 poll 接着领取后面的行，读库次数与 poll 个数同阶。
// - Error Case: 可见性重置已提交而驱动报错时，任务照常可领取，不论分区里有没有别的任务。
// - Edge Case: 存储随机报错（语句已提交或没有提交）、poll 与确认、拒绝、归还、扫描并发时，每个任务最终都被确认。
// ============================================

// claimStore 统计命中 0 行的投递 UPDATE。sameRow 非 nil 时，读库等到 cap(sameRow) 个 poll 都读完才返回。
type claimStore struct {
	Store
	wasted  atomic.Int64
	sameRow chan struct{}
	reads   atomic.Int64
	// fault 决定一条 UPDATE 是否报错；committed 表示报错之前已经提交。
	fault func() (fail, committed bool)
}

var errClaimStoreFault = errors.New("connection lost")

func (s *claimStore) GetTasksWithOptions(ctx context.Context, queueName string, partitionID int, minTaskID, maxTaskID int64, limit int, opts TaskQueryOptions) ([]*TaskRow, error) {
	s.reads.Add(1)
	rows, err := s.Store.GetTasksWithOptions(ctx, queueName, partitionID, minTaskID, maxTaskID, limit, opts)
	if s.sameRow != nil {
		select {
		case s.sameRow <- struct{}{}:
			for len(s.sameRow) < cap(s.sameRow) {
				time.Sleep(time.Millisecond)
			}
		default:
		}
	}
	return rows, err
}

func (s *claimStore) update(run func() error) error {
	if s.fault == nil {
		return run()
	}
	fail, committed := s.fault()
	if fail && !committed {
		return errClaimStoreFault
	}
	if err := run(); err != nil {
		return err
	}
	if fail {
		return errClaimStoreFault
	}
	return nil
}

func (s *claimStore) DispatchTask(ctx context.Context, queueName string, partitionID int, taskID int64, dispatchedAt time.Time) error {
	err := s.update(func() error {
		return s.Store.DispatchTask(ctx, queueName, partitionID, taskID, dispatchedAt)
	})
	if errors.Is(err, ErrTaskNotFound) {
		s.wasted.Add(1)
	}
	return err
}

func (s *claimStore) UnDispatchTask(ctx context.Context, queueName string, partitionID int, taskID int64) error {
	return s.update(func() error { return s.Store.UnDispatchTask(ctx, queueName, partitionID, taskID) })
}

func (s *claimStore) ResetTimedOutTasks(ctx context.Context, queueName string, partitionID int, opts VisibilityResetOptions) (ids []int64, err error) {
	err = s.update(func() error {
		ids, err = s.Store.ResetTimedOutTasks(ctx, queueName, partitionID, opts)
		return err
	})
	if err != nil {
		return nil, err
	}
	return ids, nil
}

func TestPhysicalQueue_PollsThatReadTheSameRowsShareThem(t *testing.T) {
	const pollers = 12
	store := &claimStore{Store: newTestStore(t)}
	pq := newRespoolTestQueue(t, store, time.Minute, defaultMaxAttempts)
	for i := range pollers {
		if err := pq.AddTask(t.Context(), fmt.Appendf(nil, "task-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	store.sameRow = make(chan struct{}, pollers)
	store.reads.Store(0)

	var delivered sync.Map
	var wg sync.WaitGroup
	for range pollers {
		wg.Go(func() {
			row, _, ok, err := pq.TryPoll(t.Context())
			if err != nil || !ok {
				t.Errorf("poll ok=%v err=%v", ok, err)
				return
			}
			if _, twice := delivered.LoadOrStore(row.TaskID, true); twice {
				t.Errorf("task %d was delivered twice", row.TaskID)
			}
		})
	}
	wg.Wait()
	if wasted := store.wasted.Load(); wasted != 0 {
		t.Fatalf("%d dispatch UPDATEs matched no row, want 0", wasted)
	}
	// 各读一行时每轮只有一个 poll 领到任务，共 12+11+…+1 = 78 次。
	if reads := store.reads.Load(); reads > 3*pollers {
		t.Fatalf("%d polls took %d reads, want at most %d", pollers, reads, 3*pollers)
	}
}

// 并发 poll 占用的内存有上限：任务数据很大、或还不知道多大时一次只读一行。
func TestPhysicalQueue_PollReadRowsFollowTheTaskSize(t *testing.T) {
	pq := newRespoolTestQueue(t, newTestStore(t), time.Minute, defaultMaxAttempts)
	pq.runtime.polling.Add(20)
	if rows := pq.runtime.pollReadRows(); rows != 1 {
		t.Fatalf("before any read a poll reads %d rows, want 1", rows)
	}
	for _, test := range []struct{ size, rows int }{{0, maxPollReadRows}, {1 << 10, maxPollReadRows}, {64 << 10, 4}, {1 << 20, 1}, {1 << 10, maxPollReadRows}} {
		if err := pq.AddTask(t.Context(), make([]byte, test.size)); err != nil {
			t.Fatal(err)
		}
		if _, _, ok, err := pq.TryPoll(t.Context()); err != nil || !ok {
			t.Fatalf("poll ok=%v err=%v", ok, err)
		}
		if rows := pq.runtime.pollReadRows(); rows != test.rows {
			t.Fatalf("after a task of %d bytes a poll reads %d rows, want %d", test.size, rows, test.rows)
		}
	}
}

func TestPhysicalQueue_ResetCommittedDespiteErrorStaysPollable(t *testing.T) {
	for _, others := range []int{0, 1} {
		t.Run(fmt.Sprintf("other tasks=%d", others), func(t *testing.T) {
			store := &claimStore{Store: newTestStore(t)}
			pq := newRespoolTestQueue(t, store, 20*time.Millisecond, defaultMaxAttempts)
			if err := pq.AddTask(t.Context(), []byte("timed out")); err != nil {
				t.Fatal(err)
			}
			if _, _, ok, err := pq.TryPoll(t.Context()); err != nil || !ok {
				t.Fatalf("poll ok=%v err=%v", ok, err)
			}
			for range others {
				if err := pq.AddTask(t.Context(), []byte("other")); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(30 * time.Millisecond)
			store.fault = func() (bool, bool) { return true, true }
			pq.RunVisibilityScanOnce(t.Context())
			store.fault = nil

			row, _, ok, err := pq.TryPoll(t.Context())
			if err != nil || !ok || string(row.Data) != "timed out" {
				t.Fatalf("task whose reset committed despite an error: row=%+v ok=%v err=%v, want it pollable", row, ok, err)
			}
		})
	}
}

// 内存认为行已占用、库里却可见（这里直接改库制造），重读之后照常投递，不空转。
func TestPhysicalQueue_ClaimedRowThatIsVisibleIsDispatched(t *testing.T) {
	store := &claimStore{Store: newTestStore(t)}
	pq := newRespoolTestQueue(t, store, time.Minute, defaultMaxAttempts)
	for _, data := range []string{"claimed", "other"} {
		if err := pq.AddTask(t.Context(), []byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	first, _, ok, err := pq.TryPoll(t.Context())
	if err != nil || !ok {
		t.Fatalf("poll ok=%v err=%v", ok, err)
	}
	if err := store.Store.UnDispatchTask(t.Context(), first.QueueName, first.PartitionID, first.TaskID); err != nil {
		t.Fatal(err)
	}
	store.reads.Store(0)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	row, _, ok, err := pq.TryPoll(ctx)
	if err != nil || !ok || row.TaskID != first.TaskID {
		t.Fatalf("row=%+v ok=%v err=%v, want task %d", row, ok, err, first.TaskID)
	}
	if reads := store.reads.Load(); reads != 2 {
		t.Fatalf("reads = %d, want 2", reads)
	}
}

func TestPhysicalQueue_EveryTaskIsAckedUnderRandomFaults(t *testing.T) {
	for seed := range uint64(12) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			// 虚拟时间：40ms 的可见性超时与机器负载无关。
			synctest.Test(t, func(t *testing.T) { ackEveryTaskUnderRandomFaults(t, seed) })
		})
	}
}

func ackEveryTaskUnderRandomFaults(t *testing.T, seed uint64) {
	const tasks, pollers = 40, 8
	var mu sync.Mutex
	rng := rand.New(rand.NewPCG(seed, 1))
	roll := func(n int) int {
		mu.Lock()
		defer mu.Unlock()
		return rng.IntN(n)
	}
	var faults atomic.Bool
	faults.Store(true)
	store := &claimStore{Store: newTestStore(t)}
	store.fault = func() (bool, bool) { return faults.Load() && roll(6) == 0, roll(2) == 0 }
	pq := newRespoolTestQueue(t, store, 40*time.Millisecond, 0)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var acked sync.Map
	var left atomic.Int64
	left.Store(tasks)
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range tasks {
			if err := pq.AddTask(ctx, fmt.Appendf(nil, "%d", i)); err != nil {
				t.Errorf("add task: %v", err)
			}
		}
	})
	wg.Go(func() {
		for ctx.Err() == nil && left.Load() > 0 {
			pq.RunVisibilityScanOnce(ctx)
			time.Sleep(10 * time.Millisecond)
		}
	})
	for range pollers {
		wg.Go(func() {
			for ctx.Err() == nil && left.Load() > 0 {
				row, token, ok, err := pq.TryPoll(ctx)
				if err != nil || !ok {
					time.Sleep(time.Millisecond)
					continue
				}
				switch roll(6) {
				case 0:
					_ = pq.Nack(ctx, token)
				case 1:
					_ = pq.ReturnLease(ctx, token)
				case 2: // 消费者崩溃，等可见性超时
				default:
					if pq.Ack(ctx, token) == nil {
						if _, twice := acked.LoadOrStore(string(row.Data), true); !twice && left.Add(-1) < tasks/4 {
							faults.Store(false)
						}
					}
				}
			}
		})
	}
	wg.Wait()
	if n := left.Load(); n != 0 {
		t.Fatalf("%d of %d tasks were never acknowledged (reads=%d wasted updates=%d)", n, tasks, store.reads.Load(), store.wasted.Load())
	}
}
