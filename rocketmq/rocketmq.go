package rocketmq

import (
	"context"
	"fmt"
	"sync"

	"github.com/aarontianqx/gopkg/common"
	rmq_client "github.com/apache/rocketmq-clients/golang/v5"
)

var (
	consumerWg          sync.WaitGroup
	switchMap           sync.Map
	consumers           = make(map[string]*consumerProxy)
	producers           = make(map[string]IProducer)
	registerMu          sync.Mutex
	producerLifecycleMu sync.RWMutex
	producersMu         sync.Mutex
)

// RegisterConsumer registers a consumer without starting it
// If defaultStart is true, the consumer switch will be enabled by default,
// allowing it to start consuming when StartAllConsumers is called
func RegisterConsumer(ctx context.Context, consumer IConsumer, defaultStart bool) {
	config := consumer.GetConfig()
	log := common.LoggerCtx(ctx)

	log.Info("Registering new consumer.",
		"jobName", config.JobName,
		"topic", config.Topic,
		"consumerGroup", config.ConsumerGroup,
		"endpoint", config.Endpoint,
		"defaultStart", defaultStart)

	proxy := &consumerProxy{
		jobName:           config.JobName,
		topic:             config.Topic,
		maxMessageNum:     config.MaxMessageNum,
		invisibleDuration: config.InvisibleDuration,
		config:            config.toRocketMQConfig(),
		handler:           consumer.Handle,
		errorClassifier:   config.ErrorClassifier,
		workerNum:         config.WorkerNum,
	}
	if config.TagExpression == "" {
		proxy.filterExpression = rmq_client.SUB_ALL
	} else {
		proxy.filterExpression = rmq_client.NewFilterExpression(config.TagExpression)
	}
	proxy.withResolvedDefaults(config.PrefetchCount)

	registerMu.Lock()
	consumers[config.JobName] = proxy
	registerMu.Unlock()

	if defaultStart {
		SetConsumerSwitch(config.JobName, true)
		log.Debug("Consumer switch enabled by default.")
	} else {
		SetConsumerSwitch(config.JobName, false)
		log.Debug("Consumer switch disabled by default.")
	}
}

// StartAllConsumers launches all registered consumer daemons; WaitStop waits for them to exit.
func StartAllConsumers(ctx context.Context) {
	registerMu.Lock()
	defer registerMu.Unlock()
	log := common.LoggerCtx(ctx)

	log.Info("Starting all registered consumers.", "count", len(consumers))
	if len(consumers) == 0 {
		log.Warn("No consumers registered to start.")
		return
	}

	for _, proxy := range consumers {
		consumerWg.Add(1)
		go proxy.StartDaemon(ctx)
	}
}

// SetConsumerSwitch enables or disables a consumer by job name
func SetConsumerSwitch(jobName string, start bool) {
	common.Logger().Info("Setting consumer switch.", "jobName", jobName, "enabled", start)
	switchMap.Store(jobName, start)
}

// GetConsumerSwitch returns the current state of a consumer switch
func GetConsumerSwitch(jobName string) bool {
	if val, ok := switchMap.Load(jobName); ok {
		if start, typeOK := val.(bool); typeOK {
			return start
		}
		common.Logger().Warn("Invalid type for consumer switch in map.", "jobName", jobName, "type", fmt.Sprintf("%T", val))
	}
	return false
}

// RegisterProducer creates a managed producer; registrations in flight when WaitStop starts are closed by it.
func RegisterProducer(ctx context.Context, config ProducerConfig) (IProducer, error) {
	log := common.LoggerCtx(ctx)
	log.Info("Registering new managed producer.", "endpoint", config.Endpoint, "topics", config.Topics)

	producerLifecycleMu.RLock()
	defer producerLifecycleMu.RUnlock()

	p, err := createProducer(ctx, config)
	if err != nil {
		return nil, err
	}

	producersMu.Lock()
	producers[p.GetID()] = p
	producersMu.Unlock()

	log.Info("Managed producer registered and started successfully.", "id", p.GetID())
	return p, nil
}

// WaitStop waits for all consumer daemons (and their sessions) to exit, then closes registered producers.
// Cancel the consumer context before calling WaitStop; registrations after its snapshot belong to the next lifecycle.
func WaitStop() {
	log := common.Logger()
	log.Info("Waiting for all consumers to stop...")
	consumerWg.Wait()

	producerLifecycleMu.Lock()
	producersMu.Lock()
	producersToClose := make([]IProducer, 0, len(producers))
	for _, p := range producers {
		producersToClose = append(producersToClose, p)
	}
	producersMu.Unlock()
	producerLifecycleMu.Unlock()

	log.Debug("Closing producers...", "count", len(producersToClose))
	for _, p := range producersToClose {
		_ = p.Close()
	}

	log.Info("All consumers and producers have stopped.")
	zlogger.Sync()
}

// removeProducer removes a producer from the global map
// This function is called in producer.Close()
func removeProducer(id string) {
	producersMu.Lock()
	delete(producers, id)
	producersMu.Unlock()
}

// createProducer initializes and starts a RocketMQ producer client.
func createProducer(ctx context.Context, config ProducerConfig) (IProducer, error) {
	log := common.LoggerCtx(ctx)
	rmqConfig := config.toRocketMQConfig()

	log.Debug("Creating RocketMQ producer client.", "endpoint", config.Endpoint, "topics", config.Topics)
	rmqProducer, err := rmq_client.NewProducer(rmqConfig, rmq_client.WithTopics(config.Topics...))
	if err != nil {
		log.Error("Failed to create RocketMQ producer client instance.", "err", err, "endpoint", config.Endpoint)
		return nil, fmt.Errorf("failed to create RocketMQ producer client for endpoint %s: %w", config.Endpoint, err)
	}

	log.Debug("Starting RocketMQ producer client.", "endpoint", config.Endpoint)
	err = rmqProducer.Start()
	if err != nil {
		log.Error("Failed to start RocketMQ producer client instance.", "err", err, "endpoint", config.Endpoint)
		return nil, fmt.Errorf("failed to start RocketMQ producer for endpoint %s: %w", config.Endpoint, err)
	}

	log.Info("RocketMQ producer client created and started successfully.", "endpoint", config.Endpoint)
	p := &producer{
		client: rmqProducer,
		id:     fmt.Sprintf("producer-%s", common.GenLogID()),
	}

	return p, nil
}
