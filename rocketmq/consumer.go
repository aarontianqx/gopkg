package rocketmq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aarontianqx/gopkg/common"
	"github.com/aarontianqx/gopkg/common/logimpl"
	"github.com/aarontianqx/gopkg/errext"
	rmq_client "github.com/apache/rocketmq-clients/golang/v5"
	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
)

// HandlerFunc processes messages from RocketMQ.
type HandlerFunc func(ctx context.Context, msg *Message) error

// IConsumer defines the interface for RocketMQ message consumers
type IConsumer interface {
	GetConfig() *ConsumerConfig
	Handle(ctx context.Context, msg *Message) error
}

// consumerProxy handles the lifecycle of a RocketMQ consumer
type consumerProxy struct {
	jobName           string
	topic             string
	filterExpression  *rmq_client.FilterExpression
	maxMessageNum     int32
	invisibleDuration time.Duration
	config            *rmq_client.Config
	handler           HandlerFunc
	errorClassifier   ConsumeErrorClassifier
	mu                sync.Mutex // Protects session field
	workerNum         int        // Number of concurrent workers
	inFlightSlots     chan struct{}
	session           *consumerSession
	sessionSeq        atomic.Uint64
}

type consumerSession struct {
	client rmq_client.SimpleConsumer
	cancel context.CancelFunc
	done   chan struct{}
	seq    uint64
}

// StartDaemon runs the consumer event loop until ctx is canceled, then stops any active session.
func (proxy *consumerProxy) StartDaemon(ctx context.Context) {
	defer consumerWg.Done()
	jobCtx := logimpl.ContextWithBaseLogInfo(ctx, &logimpl.BaseLogInfo{
		RequestID:     common.GenLogID(), // Set a unique request ID for the daemon goroutine to track its lifecycle
		JobName:       proxy.jobName,
		Topic:         proxy.topic,
		ConsumerGroup: proxy.config.ConsumerGroup,
	})
	log := common.LoggerCtx(jobCtx)

	var switchConsume bool
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	log.Info("Consumer daemon started")

	for {
		select {
		case <-ticker.C:
			enabled := GetConsumerSwitch(proxy.jobName)
			wasEnabled := switchConsume
			switchConsume = enabled
			if !enabled {
				if wasEnabled {
					log.Info("Consumer switch disabled, stopping consumer session.")
					proxy.stopSession(jobCtx)
				}
				continue
			}
			// One start attempt per tick, skipped once ctx is canceled.
			if ctx.Err() != nil || proxy.isStarted() {
				continue
			}
			if wasEnabled {
				log.Info("Consumer switch is enabled, trying to recover consumer session.")
			} else {
				log.Info("Consumer switch enabled, starting consumer.")
			}
			proxy.startSession(jobCtx)

		case <-ctx.Done():
			log.Info("Context cancelled, stopping consumer session.")
			proxy.stopSession(jobCtx)
			return
		}
	}
}

// startSession initializes and starts a full consumer session.
func (proxy *consumerProxy) startSession(ctx context.Context) {
	daemonLog := common.LoggerCtx(ctx)

	proxy.mu.Lock()
	if proxy.session != nil {
		proxy.mu.Unlock()
		daemonLog.Debug("Consumer client already running, no action taken.")
		return
	}
	sessionSeq := proxy.sessionSeq.Add(1)
	sessionCtx := logimpl.ContextWithBaseLogInfo(ctx, &logimpl.BaseLogInfo{
		RequestID:     common.GenLogID(),
		JobName:       proxy.jobName,
		Topic:         proxy.topic,
		ConsumerGroup: proxy.config.ConsumerGroup,
	})
	sessionCtx, cancel := context.WithCancel(sessionCtx)
	proxy.mu.Unlock()
	log := common.LoggerCtx(sessionCtx)

	log.Info("Starting consumer client.", "sessionSeq", sessionSeq)

	// Create SimpleConsumer instance without starting it
	client, err := rmq_client.NewSimpleConsumer(
		proxy.config,
		rmq_client.WithSimpleAwaitDuration(30*time.Second),
		rmq_client.WithSimpleSubscriptionExpressions(map[string]*rmq_client.FilterExpression{
			proxy.topic: proxy.filterExpression,
		}),
	)
	if err != nil {
		log.Error("Failed to create RocketMQ SimpleConsumer", "err", err)
		cancel()
		return
	}
	log.Info("RocketMQ SimpleConsumer instance created successfully")

	err = client.Start()
	if err != nil {
		log.Error("Start consumer client failed.", "err", err)
		cancel()
		return
	}

	session := &consumerSession{
		client: client,
		cancel: cancel,
		done:   make(chan struct{}),
		seq:    sessionSeq,
	}

	proxy.mu.Lock()
	if proxy.session != nil {
		proxy.mu.Unlock()
		daemonLog.Warn("Consumer session already exists, stopping duplicated client.", "sessionSeq", sessionSeq)
		cancel()
		if stopErr := client.GracefulStop(); stopErr != nil {
			daemonLog.Error("Failed to stop duplicated consumer client", "err", stopErr, "sessionSeq", sessionSeq)
		}
		return
	}
	proxy.session = session
	proxy.mu.Unlock()

	log.Info("Consumer client started and subscribed successfully, launching message processor.", "sessionSeq", sessionSeq)
	go proxy.runSession(sessionCtx, session)
}

// isStarted checks if the consumer is already started
func (proxy *consumerProxy) isStarted() bool {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	return proxy.session != nil
}

func (proxy *consumerProxy) runSession(ctx context.Context, session *consumerSession) {
	defer common.Recovery(ctx)
	log := common.LoggerCtx(ctx)
	defer close(session.done)
	log.Info("Consumer session pipeline started.", "sessionSeq", session.seq)

	prefetchCh := make(chan *rmq_client.MessageView, cap(proxy.inFlightSlots))

	var pipelineWg sync.WaitGroup

	pipelineWg.Add(1)
	go func() {
		defer pipelineWg.Done()
		proxy.fetchLoop(ctx, session.client, prefetchCh)
	}()

	for range proxy.workerNum {
		pipelineWg.Add(1)
		go func() {
			defer pipelineWg.Done()
			proxy.workerLoop(session.client, prefetchCh)
		}()
	}

	pipelineWg.Wait()

	if err := session.client.GracefulStop(); err != nil {
		log.Error("Error stopping consumer client.", "err", err, "sessionSeq", session.seq)
	} else {
		log.Info("Consumer client stopped successfully.", "sessionSeq", session.seq)
	}

	proxy.mu.Lock()
	if proxy.session == session {
		proxy.session = nil
	}
	proxy.mu.Unlock()
}

func (proxy *consumerProxy) fetchLoop(ctx context.Context, client rmq_client.SimpleConsumer, prefetchCh chan *rmq_client.MessageView) {
	defer close(prefetchCh)
	log := common.LoggerCtx(ctx)

	for {
		receiveNum, ok := proxy.acquireInFlight(ctx)
		if !ok {
			return
		}
		if ctx.Err() != nil {
			proxy.releaseInFlight(receiveNum)
			return
		}

		start := time.Now()
		msgs, err := client.Receive(ctx, receiveNum, proxy.invisibleDuration)
		if err != nil {
			proxy.releaseInFlight(receiveNum)
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return
			}

			if isIdleReceiveErr(err) {
				if !waitIdleBackoff(ctx, start) {
					return
				}
				continue
			}

			log.Warn("Error receiving messages, will retry", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
			continue
		}

		proxy.releaseInFlight(receiveNum - int32(len(msgs)))
		if len(msgs) == 0 {
			if !waitIdleBackoff(ctx, start) {
				return
			}
			continue
		}

		log.Debug("Received messages.", "count", len(msgs))
		for _, msg := range msgs {
			// Hand the whole fetched batch to workers; do not abort midway.
			prefetchCh <- msg
		}

		if ctx.Err() != nil {
			log.Debug("Fetch loop exits after draining fetched batch due to cancelled context.")
			return
		}
	}
}

const (
	batchCoalesceTimeout = 10 * time.Millisecond
	receiveIdleBackoff   = 100 * time.Millisecond
)

// isIdleReceiveErr matches empty-poll statuses returned by the SDK on an idle long poll.
func isIdleReceiveErr(err error) bool {
	if errRpc, ok := rmq_client.AsErrRpcStatus(err); ok && errRpc.GetCode() == int32(v2.Code_MESSAGE_NOT_FOUND) {
		return true
	}
	return strings.Contains(err.Error(), "CODE=DEADLINE_EXCEEDED")
}

// waitIdleBackoff waits out receiveIdleBackoff only when Receive returned faster than that.
func waitIdleBackoff(ctx context.Context, start time.Time) bool {
	remaining := receiveIdleBackoff - time.Since(start)
	if remaining <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Coalesce free slots only while workers still have queued work.
func (proxy *consumerProxy) acquireInFlight(ctx context.Context) (int32, bool) {
	maxBatch := proxy.maxMessageNum
	extra := cap(proxy.inFlightSlots) - proxy.workerNum
	target := int32(min(int(maxBatch), (extra+1)/2))

	select {
	case proxy.inFlightSlots <- struct{}{}:
	case <-ctx.Done():
		return 0, false
	}
	n := proxy.takeFreeSlots(1, maxBatch)
	if n >= target {
		return n, true
	}

	timer := time.NewTimer(batchCoalesceTimeout)
	defer timer.Stop()
	for n < target {
		select {
		case proxy.inFlightSlots <- struct{}{}:
			n = proxy.takeFreeSlots(n+1, maxBatch)
		case <-timer.C:
			return n, true
		case <-ctx.Done():
			proxy.releaseInFlight(n)
			return 0, false
		}
	}
	return n, true
}

func (proxy *consumerProxy) takeFreeSlots(n, limit int32) int32 {
	for n < limit {
		select {
		case proxy.inFlightSlots <- struct{}{}:
			n++
		default:
			return n
		}
	}
	return n
}

func (proxy *consumerProxy) releaseInFlight(n int32) {
	for ; n > 0; n-- {
		select {
		case <-proxy.inFlightSlots:
		default:
			return
		}
	}
}

func (proxy *consumerProxy) workerLoop(client rmq_client.SimpleConsumer, prefetchCh <-chan *rmq_client.MessageView) {
	for mv := range prefetchCh {
		proxy.consumeSingleAndAck(client, mv)
		proxy.releaseInFlight(1)
	}
}

func (proxy *consumerProxy) consumeSingleAndAck(client rmq_client.SimpleConsumer, mv *rmq_client.MessageView) {
	ctx := buildConsumeContext(proxy, mv)
	defer common.Recovery(ctx)

	msg := fromMessageView(mv)
	log := common.LoggerCtx(ctx).With("tag", msg.Tag, "keys", msg.Keys, "messageGroup", msg.MessageGroup)

	log.Info("Handling message.", "attempt", msg.DeliveryAttempt)
	handleErr := proxy.handler(ctx, msg)
	action := ConsumeErrorActionAck
	if handleErr != nil {
		action = proxy.classifyConsumeError(ctx, msg, handleErr)
		if action != ConsumeErrorActionAck {
			log.Error("failed to handle message, message left unacked for redelivery.", consumeOutcomeAttrs(action, msg.DeliveryAttempt, handleErr, nil)...)
			return
		}
	}

	// The SDK's Ack can return nil on non-OK broker statuses.
	if ackErr := client.Ack(ctx, mv); ackErr != nil {
		log.Error("failed to ack message", consumeOutcomeAttrs(action, msg.DeliveryAttempt, handleErr, ackErr)...)
		return
	}
	if handleErr != nil {
		log.Error("failed to handle message, ack called per policy.", consumeOutcomeAttrs(action, msg.DeliveryAttempt, handleErr, nil)...)
		return
	}
	log.Debug("Message handled.", "attempt", msg.DeliveryAttempt)
}

func consumeOutcomeAttrs(action ConsumeErrorAction, attempt int32, handleErr, ackErr error) []any {
	name := "requeue"
	if action == ConsumeErrorActionAck {
		name = "ack"
	}
	err := handleErr
	if err == nil {
		err = ackErr
	} else if ackErr != nil {
		err = fmt.Errorf("handle: %w, ack: %w", handleErr, ackErr)
	}
	attrs := []any{"attempt", attempt, "action", name, "err", err}
	if b, ok := errext.AsBizError(handleErr); ok {
		attrs = append(attrs, "errcode", b.Code(), "errtrace", b.StackTrace().String())
	}
	return attrs
}

func (proxy *consumerProxy) classifyConsumeError(ctx context.Context, msg *Message, err error) ConsumeErrorAction {
	classifier := proxy.errorClassifier
	if classifier == nil {
		classifier = DefaultConsumeErrorClassifier
	}
	return classifier(ctx, msg, err)
}

// stopSession gracefully stops the current consumer session.
func (proxy *consumerProxy) stopSession(ctx context.Context) {
	log := common.LoggerCtx(ctx)

	proxy.mu.Lock()
	session := proxy.session
	proxy.mu.Unlock()

	if session == nil {
		log.Debug("Consumer client already stopped or not initialized.")
		return
	}

	log.Info("Stopping consumer session...", "sessionSeq", session.seq)
	session.cancel()
	<-session.done
	log.Info("Consumer session stopped.", "sessionSeq", session.seq)
}

func (proxy *consumerProxy) withResolvedDefaults(prefetchCount *int) {
	if proxy.maxMessageNum <= 0 {
		proxy.maxMessageNum = 32
	}
	if proxy.invisibleDuration <= 0 {
		proxy.invisibleDuration = 30 * time.Second
	}
	if proxy.workerNum <= 0 {
		proxy.workerNum = 1
	}
	extra := max(2*proxy.workerNum, int(proxy.maxMessageNum))
	if prefetchCount != nil && *prefetchCount >= 0 {
		extra = *prefetchCount
	}
	proxy.inFlightSlots = make(chan struct{}, proxy.workerNum+extra)
}
