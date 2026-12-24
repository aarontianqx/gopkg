package rocketmq

import (
	"context"
	"sync"
	"time"

	"github.com/aarontianqx/gopkg/common"
	rmq_client "github.com/apache/rocketmq-clients/golang/v5"
)

// IProducer defines methods for producing messages to RocketMQ
type IProducer interface {
	// Send sends a message synchronously
	Send(ctx context.Context, msg *Message) error
	// SendAsync sends a message asynchronously
	SendAsync(ctx context.Context, msg *Message, callback func(error))
	// SendDelay sends a delayed message
	SendDelay(ctx context.Context, msg *Message, delay time.Duration) error
	// SendDelayAsync sends a delayed message asynchronously
	SendDelayAsync(ctx context.Context, msg *Message, delay time.Duration, callback func(error))
	// Close gracefully shuts down the producer
	Close() error
	// GetID returns the producer's unique identifier
	GetID() string
}

// producer wraps the RocketMQ producer client; Close is idempotent.
type producer struct {
	id       string
	client   rmq_client.Producer
	stopOnce sync.Once
}

// GetID returns the producer's unique identifier
func (p *producer) GetID() string {
	return p.id
}

func (p *producer) Send(ctx context.Context, msg *Message) error {
	rmqMsg := msg.toRocketMQMessage()

	// Inject tracing and request identifiers into message properties.
	injectTraceToMessage(ctx, rmqMsg)

	// The Send method of the underlying client is blocking.
	_, err := p.client.Send(ctx, rmqMsg)
	if err != nil {
		common.LoggerCtx(ctx).Error("Failed to send synchronous message.",
			"topic", msg.Topic, "tag", msg.Tag, "keys", msg.Keys, "err", err)
	}
	return err
}

func (p *producer) SendAsync(ctx context.Context, msg *Message, callback func(error)) {
	rmqMsg := msg.toRocketMQMessage()

	// Inject tracing and request identifiers into message properties.
	injectTraceToMessage(ctx, rmqMsg)

	// The SendAsync method of the underlying client is non-blocking.
	// The provided callback will be invoked upon completion or error.
	p.client.SendAsync(ctx, rmqMsg, func(_ context.Context, _ []*rmq_client.SendReceipt, err error) {
		// Error logging for async send failures is handled within this callback wrapper if an error occurs.
		if err != nil {
			common.LoggerCtx(ctx).Error("Failed to send asynchronous message.",
				"topic", msg.Topic, "tag", msg.Tag, "keys", msg.Keys, "err", err)
		}
		callback(err)
	})
}

func (p *producer) SendDelay(ctx context.Context, msg *Message, delay time.Duration) error {
	rmqMsg := msg.toRocketMQDelayMessage(delay)

	// Inject tracing and request identifiers into message properties.
	injectTraceToMessage(ctx, rmqMsg)

	_, err := p.client.Send(ctx, rmqMsg)
	if err != nil {
		common.LoggerCtx(ctx).Error("Failed to send delayed message.",
			"topic", msg.Topic, "tag", msg.Tag, "keys", msg.Keys, "delay", delay.String(), "err", err)
	}
	return err
}

func (p *producer) SendDelayAsync(ctx context.Context, msg *Message, delay time.Duration, callback func(error)) {
	rmqMsg := msg.toRocketMQDelayMessage(delay)

	// Inject tracing and request identifiers into message properties.
	injectTraceToMessage(ctx, rmqMsg)

	p.client.SendAsync(ctx, rmqMsg, func(_ context.Context, _ []*rmq_client.SendReceipt, err error) {
		if err != nil {
			common.LoggerCtx(ctx).Error("Failed to send asynchronous delayed message.",
				"topic", msg.Topic, "tag", msg.Tag, "keys", msg.Keys, "delay", delay.String(), "err", err)
		}
		callback(err)
	})
}

// Close gracefully shuts down the producer once and removes it from the registry after stopping.
func (p *producer) Close() error {
	log := common.Logger() // Use a general logger as context might be done.
	var err error
	p.stopOnce.Do(func() {
		log.Info("Attempting to stop producer client.", "id", p.id)
		err = p.client.GracefulStop()
		if err != nil {
			log.Error("Error stopping producer client.", "id", p.id, "err", err)
		} else {
			log.Info("Producer client stopped successfully.", "id", p.id)
		}

		if p.id != "" {
			removeProducer(p.id)
		}
	})
	return err
}
