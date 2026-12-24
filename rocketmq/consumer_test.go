package rocketmq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	rmq_client "github.com/apache/rocketmq-clients/golang/v5"
)

type fakeSimpleConsumer struct {
	rmq_client.SimpleConsumer
	receive  func(ctx context.Context, maxMessageNum int32) ([]*rmq_client.MessageView, error)
	ackCalls int
}

func (f *fakeSimpleConsumer) Receive(ctx context.Context, maxMessageNum int32, _ time.Duration) ([]*rmq_client.MessageView, error) {
	return f.receive(ctx, maxMessageNum)
}

func (f *fakeSimpleConsumer) Ack(context.Context, *rmq_client.MessageView) error {
	f.ackCalls++
	return nil
}

func TestConsumeSingleAndAckDecision(t *testing.T) {
	handlerErr := errors.New("handle failed")
	ackPolicy := func(context.Context, *Message, error) ConsumeErrorAction { return ConsumeErrorActionAck }
	unknownPolicy := func(context.Context, *Message, error) ConsumeErrorAction { return ConsumeErrorAction(99) }

	for _, tt := range []struct {
		name       string
		handlerErr error
		classifier ConsumeErrorClassifier
		wantAcks   int
	}{
		{name: "handler error defaults to requeue", handlerErr: handlerErr},
		{name: "unknown action requeues", handlerErr: handlerErr, classifier: unknownPolicy},
		{name: "ack policy acks once", handlerErr: handlerErr, classifier: ackPolicy, wantAcks: 1},
		{name: "handler success acks once", wantAcks: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			classifyCalls := 0
			var classifier ConsumeErrorClassifier
			if tt.classifier != nil {
				classifier = func(ctx context.Context, msg *Message, err error) ConsumeErrorAction {
					classifyCalls++
					return tt.classifier(ctx, msg, err)
				}
			}
			proxy := &consumerProxy{
				config:          &rmq_client.Config{ConsumerGroup: "g"},
				handler:         func(context.Context, *Message) error { return tt.handlerErr },
				errorClassifier: classifier,
			}
			client := &fakeSimpleConsumer{}

			proxy.consumeSingleAndAck(client, &rmq_client.MessageView{})

			if client.ackCalls != tt.wantAcks {
				t.Fatalf("ack calls = %d, want %d", client.ackCalls, tt.wantAcks)
			}
			if tt.classifier != nil && classifyCalls != 1 {
				t.Fatalf("classifier calls = %d, want 1", classifyCalls)
			}
		})
	}
}

func waitDone(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
	}
}

func TestFetchLoopWithoutExtraPrefetch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	proxy := &consumerProxy{
		jobName: "long-task", topic: "t", maxMessageNum: 8, invisibleDuration: 15 * time.Minute,
		config: &rmq_client.Config{ConsumerGroup: "g"}, workerNum: 1,
	}
	proxy.withResolvedDefaults(new(int))

	var firstHandled atomic.Bool
	started, release, secondHandled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	handled := 0
	proxy.handler = func(context.Context, *Message) error {
		handled++
		if handled == 2 {
			close(secondHandled)
			return nil
		}
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		firstHandled.Store(true)
		return nil
	}

	receiveCalls := 0
	client := &fakeSimpleConsumer{
		receive: func(ctx context.Context, maxNum int32) ([]*rmq_client.MessageView, error) {
			receiveCalls++
			if maxNum != 1 {
				t.Errorf("Receive #%d maxNum = %d, want 1", receiveCalls, maxNum)
			}
			switch receiveCalls {
			case 1:
				return []*rmq_client.MessageView{{}}, nil
			case 2:
				if !firstHandled.Load() {
					t.Error("second Receive happened before the first message finished handling")
				}
				return nil, errors.New("CODE=DEADLINE_EXCEEDED")
			case 3:
				return []*rmq_client.MessageView{{}}, nil
			default:
				<-ctx.Done()
				return nil, ctx.Err()
			}
		},
	}

	prefetchCh := make(chan *rmq_client.MessageView, cap(proxy.inFlightSlots))
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); proxy.fetchLoop(ctx, client, prefetchCh) }()
	go func() { defer wg.Done(); proxy.workerLoop(client, prefetchCh) }()

	waitDone(t, started, "first message not handled")
	close(release)
	waitDone(t, secondHandled, "fetch did not continue after handling completed or receive failed")
	cancel()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	waitDone(t, done, "fetch/worker loops did not exit after cancel")
}

func TestAcquireInFlightCoalescesBatch(t *testing.T) {
	extra := 3
	proxy := &consumerProxy{workerNum: 2, maxMessageNum: 2}
	proxy.withResolvedDefaults(&extra) // cap 5, coalesce target min(2, ceil(3/2)) = 2

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, want := range []int32{2, 2} {
		if n, ok := proxy.acquireInFlight(ctx); !ok || n != want {
			t.Fatalf("acquire = (%d, %v), want (%d, true)", n, ok, want)
		}
	}

	// Two workers are busy and two messages are queued.
	start := time.Now()
	n, ok := proxy.acquireInFlight(ctx)
	if elapsed := time.Since(start); !ok || n != 1 || elapsed < batchCoalesceTimeout {
		t.Fatalf("coalesced acquire = (%d, %v) after %v, want (1, true) after >= %v", n, ok, elapsed, batchCoalesceTimeout)
	}
}
