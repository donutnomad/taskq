package matching

import (
	"context"
	"sync"
	"testing"
	"time"
)

// 关闭与在途 RPC、reconcile 重叠时不再新建分区：漏掉的分区没有人关闭，在进程存活期间一直续约分区锁，接手的节点拿不到它。
func TestClosedPartitionManagerLoadsNoPartition(t *testing.T) {
	const self = "127.0.0.1:18888"
	for range 20 {
		pm := newReconcileTestManager(t, &slowReleaseLockStore{}, newStubResolver(self), self, "q", 4)
		// 分区数已在缓存里：关闭之后的请求不会在查询配置时失败。
		if _, err := pm.getOrLoadPartition(t.Context(), "q", 0, accessRead); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		var overlapping sync.WaitGroup
		for partition := range 4 {
			overlapping.Go(func() {
				for ctx.Err() == nil {
					_, _ = pm.getOrLoadPartition(ctx, "q", partition, accessRead)
				}
			})
		}
		overlapping.Go(func() {
			for ctx.Err() == nil {
				pm.reconcile()
			}
		})
		time.Sleep(5 * time.Millisecond)
		pm.close()
		overlapping.Wait()
		cancel()
		pm.mu.Lock()
		left := len(pm.partitions)
		pm.mu.Unlock()
		if left != 0 {
			t.Fatalf("%d partitions were loaded after the manager closed", left)
		}
	}
}
