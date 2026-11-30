package queue

import (
	"context"
	"database/sql/driver"
	"sync/atomic"
	"testing"
	"time"
)

// 隐藏任务的 UPDATE 已提交、驱动却报告了错误（连接在读应答时断开）时，本进程不知道这次投递，行在库里却已隐藏。
// 可见性扫描要把它放回可见，不能等可见性超时。UPDATE 没有提交时行一直可见，可能已被下一次 poll 投出去，
// 扫描不能撤回那次投递，否则同一任务会被交付两次。
type uncertainDispatchStore struct {
	*countingStore
	fail   atomic.Bool
	commit bool
}

func (s *uncertainDispatchStore) DispatchTask(ctx context.Context, queueName string, partitionID int, taskID int64, dispatchedAt time.Time) error {
	if !s.fail.Load() {
		return s.countingStore.DispatchTask(ctx, queueName, partitionID, taskID, dispatchedAt)
	}
	if s.commit {
		if err := s.countingStore.DispatchTask(ctx, queueName, partitionID, taskID, dispatchedAt); err != nil {
			return err
		}
	}
	return driver.ErrBadConn
}

func newUncertainDispatchQueue(t *testing.T, commit bool) (*PhysicalQueue, *uncertainDispatchStore) {
	t.Helper()
	store := &uncertainDispatchStore{countingStore: &countingStore{Store: newTestStore(t)}, commit: commit}
	// 可见性超时取一分钟：任务只能经本测试关心的撤回路径重新可见。
	pq, err := newPhysicalQueue(context.Background(), store, "uncertain-q", 0, time.Minute, defaultMaxAttempts, "owner")
	if err != nil {
		t.Fatal(err)
	}
	startTestWriterTask(t, pq)
	t.Cleanup(pq.Close)
	return pq, store
}

func TestPhysicalQueue_CommittedDispatchReportedAsErrorIsReturnedByVisibilityScan(t *testing.T) {
	pq, store := newUncertainDispatchQueue(t, true)
	ctx := context.Background()
	if err := pq.AddTask(ctx, []byte("uncertain")); err != nil {
		t.Fatal(err)
	}
	store.fail.Store(true)
	if _, _, ok, err := pq.TryPoll(ctx); err == nil || ok {
		t.Fatalf("poll ok=%v err=%v, want the dispatch error", ok, err)
	}
	store.fail.Store(false)

	pq.RunVisibilityScanOnce(ctx)
	row, _, ok, err := pq.TryPoll(ctx)
	if err != nil || !ok || string(row.Data) != "uncertain" {
		t.Fatalf("task hidden by a dispatch whose result was uncertain: row=%+v ok=%v err=%v, want it pollable after one visibility scan", row, ok, err)
	}
}

func TestPhysicalQueue_UncommittedDispatchErrorIsNotUndoneAfterRedelivery(t *testing.T) {
	pq, store := newUncertainDispatchQueue(t, false)
	ctx := context.Background()
	if err := pq.AddTask(ctx, []byte("once")); err != nil {
		t.Fatal(err)
	}
	store.fail.Store(true)
	if _, _, ok, err := pq.TryPoll(ctx); err == nil || ok {
		t.Fatalf("poll ok=%v err=%v, want the dispatch error", ok, err)
	}
	store.fail.Store(false)
	// UPDATE 没有提交：行仍可见，下一次 poll 正常投递它。
	time.Sleep(2 * time.Millisecond)
	if row, _, ok, err := pq.TryPoll(ctx); err != nil || !ok || string(row.Data) != "once" {
		t.Fatalf("redelivery: row=%+v ok=%v err=%v", row, ok, err)
	}

	pq.RunVisibilityScanOnce(ctx)
	if row, _, ok, err := pq.TryPoll(ctx); err != nil || ok {
		t.Fatalf("task delivered twice after the visibility scan: row=%+v ok=%v err=%v", row, ok, err)
	}
}
