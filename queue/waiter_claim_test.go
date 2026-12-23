package queue

import (
	"context"
	"sync"
	"testing"
	"time"
)

type dispatchBarrierStore struct {
	Store
	dispatched chan struct{}
	release    chan struct{}
	once       sync.Once
}

func (s *dispatchBarrierStore) DispatchTask(ctx context.Context, queueName string, partitionID int, taskID int64, dispatchedAt time.Time) error {
	if err := s.Store.DispatchTask(ctx, queueName, partitionID, taskID, dispatchedAt); err != nil {
		return err
	}
	s.once.Do(func() { close(s.dispatched) })
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestPollWaiterDeliveryWinsConcurrentCancellation(t *testing.T) {
	pq, _ := newTestPhysicalQueue(t)
	waiter := pq.RegisterWaiter()

	if err := pq.AddTask(context.Background(), []byte("claimed")); err != nil {
		t.Fatal(err)
	}
	<-waiter.Ready()
	if waiter.Cancel() {
		t.Fatal("expected completed delivery to win cancellation")
	}

	result, ok := waiter.Claim()
	if !ok {
		t.Fatal("expected delivered task to remain claimable")
	}
	if result.Row == nil || string(result.Row.Data) != "claimed" {
		t.Fatalf("unexpected claimed result: %+v", result)
	}
}

func TestPollWaiterCancellationMakesTaskImmediatelyReadable(t *testing.T) {
	store := &dispatchBarrierStore{
		Store:      newTestStore(t),
		dispatched: make(chan struct{}),
		release:    make(chan struct{}),
	}
	pq, err := newPhysicalQueue(context.Background(), store, "claim-race-q", 0, time.Minute, defaultMaxAttempts, "owner")
	if err != nil {
		t.Fatal(err)
	}
	startTestWriterTask(t, pq)
	t.Cleanup(pq.Close)
	waiter := pq.RegisterWaiter()

	addDone := make(chan error, 1)
	go func() {
		addDone <- pq.AddTask(context.Background(), []byte("available"))
	}()
	select {
	case <-store.dispatched:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for dispatched task")
	}
	if !waiter.Cancel() {
		t.Fatal("expected timeout cancellation to win before delivery claim")
	}
	close(store.release)
	if err := <-addDone; err != nil {
		t.Fatal(err)
	}

	row, _, ok := awaitTestPoll(t, pq, PollOptions{})
	if !ok || row == nil || string(row.Data) != "available" {
		t.Fatalf("expected canceled waiter task to be immediately readable, got ok=%v row=%+v", ok, row)
	}
}

// 关闭时投递已经提交而 waiter 已撤下：Close 等投递收尾、把任务放回可见状态之后才返回。进程随后退出时，下一个 owner
// 立即能领到它，不等可见性超时。
func TestPhysicalQueue_CloseWaitsForTheDeliveryToSettle(t *testing.T) {
	store := &dispatchBarrierStore{Store: newTestStore(t), dispatched: make(chan struct{}), release: make(chan struct{})}
	pq := newRespoolTestQueue(t, store, time.Minute, defaultMaxAttempts)
	pq.RegisterWaiter()
	if err := pq.AddTask(t.Context(), []byte("handed over")); err != nil {
		t.Fatal(err)
	}
	<-store.dispatched

	closed := make(chan struct{})
	go func() {
		pq.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned while a dispatched task was still unsettled")
	case <-time.After(50 * time.Millisecond):
	}
	close(store.release)
	<-closed

	next := newRespoolTestQueue(t, store.Store, time.Minute, defaultMaxAttempts)
	row, _, ok, err := next.TryPoll(t.Context())
	if err != nil || !ok || string(row.Data) != "handed over" {
		t.Fatalf("next owner's poll row=%+v ok=%v err=%v, want the task", row, ok, err)
	}
}
