package resilience

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestKafkaRetryQueueWorkersStartsOnlyOneWorkerPerGroup(t *testing.T) {
	workers := &KafkaRetryQueueWorkers{}
	var started atomic.Int32
	block := make(chan struct{})
	run := func(context.Context) error {
		started.Add(1)
		<-block
		return nil
	}
	workers.start(context.Background(), "chat-recovery", run, nil)
	workers.start(context.Background(), "chat-recovery", run, nil)
	workers.start(context.Background(), "order-recovery", run, nil)
	deadline := time.Now().Add(time.Second)
	for started.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := started.Load(); got != 2 {
		t.Fatalf("active workers = %d, want one per the two distinct groups", got)
	}
	close(block)
}
