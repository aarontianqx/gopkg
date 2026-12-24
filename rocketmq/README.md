# RocketMQ Package

This package provides a high-level wrapper around the Apache RocketMQ Clients Golang v5 SDK for easier integration in Go applications. 
It implements both consumer and producer functionality with built-in support for graceful shutdown, 
connection management, and error handling.

## Features

- **Managed Consumers**
  - Multiple consumer support with consistent lifecycle management
  - Dynamic start/stop control via consumer switches
  - Graceful shutdown handling for clean application exits
  - Simplified error handling for common failures
  - Automatic message acknowledgment

- **Managed Producers**
  - Support for both synchronous and asynchronous message production
  - Delayed message delivery support
  - Message tagging and key support
  - Centralized lifecycle management with graceful shutdown

## Consumer Usage

### Basic Setup

```go
import (
    "context"
    "os"
    "os/signal"
    "syscall"
    "time"
    
    "github.com/aarontianqx/gopkg/common"
    "github.com/aarontianqx/gopkg/common/logimpl"
    "github.com/aarontianqx/gopkg/rocketmq"
)

// Initialize the common logger
func init() {
    common.InitLogger(
        logimpl.WithLevel(slog.LevelDebug),
        logimpl.WithAddSource(true),
        logimpl.WithOutput(os.Stdout),
        logimpl.WithFormat("text"),
    )
}

// Implement the Consumer interface
type MyConsumer struct {
    config rocketmq.ConsumerConfig
}

func (c *MyConsumer) GetConfig() *rocketmq.ConsumerConfig {
    return &c.config
}

func (c *MyConsumer) Handle(ctx context.Context, msg *rocketmq.Message) error {
    // Process message
    log := common.LoggerCtx(ctx)
    log.Info("Received message", "tag", msg.Tag, "body", string(msg.Body))
    return nil
}

func main() {
    // Create a cancelable context for shutdown control
    ctx, cancel := context.WithCancel(context.Background())
    
    // Setup signal handling for graceful shutdown
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    go func() {
        sig := <-sigChan
        fmt.Printf("Received signal: %v, initiating shutdown\n", sig)
        cancel() // Cancel the context to trigger shutdown
    }()
    
    // Create and register consumer
    consumer := &MyConsumer{
        config: rocketmq.ConsumerConfig{
            JobName:           "my-consumer",
            Topic:             "my-topic",
            Endpoint:          "localhost:8081",
            ConsumerGroup:     "my-group",
            MaxMessageNum:     32,              // Maximum messages to fetch in one receive call
            InvisibleDuration: 30 * time.Second, // Message invisible duration
            WorkerNum:         5,               // Enable 5 concurrent workers for faster processing
            // Optional: classify consume errors for Ack/Requeue decisions.
            // Nil means default behavior: all handler errors are requeued (not acked).
            // ErrorClassifier: rocketmq.BizErrorNonRetryableClassifier,
            // Authentication (if needed)
            // AccessKey:     "your-access-key",
            // AccessSecret:  "your-secret-key",
        },
    }
    
    // Register the consumer with auto-start enabled
    rocketmq.RegisterConsumer(ctx, consumer, true)
    
    // Start all registered consumers
    rocketmq.StartAllConsumers(ctx)
    
    // Block until context is cancelled (by signal handler)
    <-ctx.Done()
    fmt.Println("Context cancelled, shutting down...")
    
    // Wait for all consumers and producers to stop after shutdown
    rocketmq.WaitStop()
    fmt.Println("All consumers and producers stopped, exiting")
}
```

## Producer Usage

### Synchronous and Asynchronous Producer

```go
import (
    "context"
    "fmt"
    "os"
    "os/signal"
    "syscall"
    "sync"
    
    "github.com/aarontianqx/gopkg/common"
    "github.com/aarontianqx/gopkg/common/logimpl"
    "github.com/aarontianqx/gopkg/rocketmq"
)

func main() {
    // Initialize the common logger
    common.InitLogger(
        logimpl.WithLevel(slog.LevelDebug),
        logimpl.WithAddSource(true),
        logimpl.WithOutput(os.Stdout),
        logimpl.WithFormat("text"),
    )

    // Create a cancelable context for shutdown control
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()
    
    // Setup signal handling for graceful shutdown
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    go func() {
        sig := <-sigChan
        common.Logger().Info("Received signal, initiating shutdown", "signal", sig)
        cancel() // Cancel the context to trigger shutdown
    }()
    
    // Define parameters
    topic := "my-topic"
    
    // Create and register a producer
    producer, err := rocketmq.RegisterProducer(ctx, rocketmq.ProducerConfig{
        Endpoint: "localhost:8081",
        Topics:   []string{topic},
        // Authentication (if needed)
        // AccessKey: "your-access-key",
        // AccessSecret: "your-secret-key",
    })
    if err != nil {
        common.Logger().Error("Failed to create producer", "err", err)
        return
    }
    
    // Send message synchronously
    common.Logger().Info("Sending synchronous messages...")
    for i := 0; i < 5; i++ {
        msg := &rocketmq.Message{
            Topic: topic,
            Tag:   "test-tag",
            Keys:  []string{fmt.Sprintf("key-%d", i)},
            Body:  []byte(fmt.Sprintf("This is a synchronous message - %d", i)),
        }
        err = producer.Send(ctx, msg)
        if err != nil {
            common.Logger().Error("Failed to send synchronous message", "err", err)
        } else {
            common.Logger().Info("Successfully sent synchronous message", "key", msg.Keys[0])
        }
    }
    
    // Send asynchronous messages
    var wg sync.WaitGroup
    for i := 0; i < 3; i++ {
        wg.Add(1)
        messageNum := i
        go func() {
            defer wg.Done()

            msg := &rocketmq.Message{
                Topic: topic,
                Tag:   "async-tag",
                Keys:  []string{fmt.Sprintf("async-key-%d", messageNum)},
                Body:  []byte(fmt.Sprintf("This is async message #%d", messageNum)),
            }

            common.Logger().Info("Sending asynchronous message", "number", messageNum)

            // Send message asynchronously with callback
            producer.SendAsync(ctx, msg, func(err error) {
                if err != nil {
                    common.Logger().Error("Failed to send async message", "number", messageNum, "err", err)
                    return
                }
                common.Logger().Info("Successfully delivered async message", "number", messageNum)
            })
        }()
    }

    // Send a delayed message
    common.Logger().Info("Sending delayed message...")
    delayMsg := &rocketmq.Message{
        Topic: topic,
        Tag:   "delay-tag",
        Keys:  []string{"delay-key-1"},
        Body:  []byte("This is a message that will be delivered after 5 seconds"),
    }
    err = producer.SendDelay(ctx, delayMsg, 5*time.Second)
    if err != nil {
        common.Logger().Error("Failed to send delayed message", "err", err)
    } else {
        common.Logger().Info("Successfully sent delayed message", "key", delayMsg.Keys[0])
    }
    
    // Wait for all async messages to be sent or context to be cancelled
    go func() {
        wg.Wait()
        common.Logger().Info("All async messages sent")
    }()
    
    // Wait for context cancellation (e.g., from signal handler)
    <-ctx.Done()
    common.Logger().Info("Context cancelled, shutting down...")
    
    // Wait for all producers to stop
    rocketmq.WaitStop()
    common.Logger().Info("All producers stopped, exiting")
}
```

## Consumer Controls

You can dynamically enable or disable specific consumers:

```go
// Enable a consumer
rocketmq.SetConsumerSwitch("my-consumer", true)

// Disable a consumer
rocketmq.SetConsumerSwitch("my-consumer", false)

// Check if a consumer is enabled
isEnabled := rocketmq.GetConsumerSwitch("my-consumer")
```

## Important Implementation Notes

1. **Pipeline Processing**: The consumer uses a fetch-worker pipeline:
   - All modes bound total in-flight messages (processing + prefetched and queued) to `WorkerNum + extra` via in-flight slots; the prefetch channel only transfers and buffers messages (capacity equals the in-flight cap)
   - `extra` defaults to `max(2*WorkerNum, MaxMessageNum)` when `PrefetchCount` is `nil` or negative, and equals `N` when `PrefetchCount` is `N >= 0`. The default in-flight cap matches `v0.1.4` (older versions such as `v0.1.0` fetched only for idle workers and had a smaller cap), but fetch timing and batch sizes may differ because slots now also count messages being processed
   - Each `Receive` waits for one free slot (cancelable) and coalesces free slots for up to 10ms while the batch is below `min(MaxMessageNum, ceil(extra/2))` and workers still have queued work, never exceeding `MaxMessageNum`. Unused slots are returned on cancel, receive errors, empty or partial batches; each slot is released after handling and Ack finish
   - Use `PrefetchCount = 0` (no extra prefetch) for long-running handlers whose runtime is close to `InvisibleDuration`, so queued messages do not burn their invisibility window while all workers are busy
   - A fixed worker pool (`WorkerNum`) processes and ACKs messages in parallel

2. **Configuration Options**:
   - `MaxMessageNum`: Maximum messages to receive in a single poll (default: 32)
   - `InvisibleDuration`: Message invisible duration after being pulled (default: 30s)
   - `WorkerNum`: Number of concurrent workers for message processing (default: 1)
   - `ErrorClassifier`: Optional callback to classify consume errors into `Ack` or `Requeue`
   - `PrefetchCount`: Optional `*int` for extra in-flight messages beyond workers (`nil` or negative: `max(2*WorkerNum, MaxMessageNum)`, `0`: disabled, `N > 0`: up to `N` extra)

3. **Graceful Shutdown**: Cancel the context passed to `StartAllConsumers` before calling `WaitStop`:
   - `WaitStop` first waits for every consumer daemon started by `StartAllConsumers` (including any starting or recovering session) to exit, so consumers draining in-flight messages can still publish follow-up messages. Each daemon tick attempts at most one start and skips new starts once canceled, but an SDK `Start` already in progress cannot be interrupted by cancellation and `WaitStop` waits for it to return
   - It then waits for in-flight `RegisterProducer` calls to finish, snapshots all registered producers, and closes them outside locks. Registrations that start after this snapshot belong to the next lifecycle and can be used and closed normally
   - Session context cancellation interrupts blocking `Receive` calls immediately; fetched batches are handed to workers and drained before the client stops
   - Producers are not closed by context cancellation; `Close` stops synchronously once and unregisters the producer only after stopping

4. **Error Handling**: Common RocketMQ errors are handled gracefully:
   - On handler error, `ErrorClassifier` runs once and the consumer logs a single ERROR outcome with `attempt` (`Message.DeliveryAttempt`), `action` (`ack` / `requeue`), `err`, and for `BizError` also `errcode` and `errtrace`. Ack is only a delivery decision; handlers should return `nil` for expected skips:
     - `ConsumeErrorActionAck`: call Ack and log ERROR; if Ack also returns an error, `err` is a multi-cause error (`handle: %w, ack: %w`) with BizError metadata still taken from the handler error
     - `ConsumeErrorActionRequeue` (default, and any unrecognized action): leave the message unacked for redelivery and log ERROR
   - Before invoking the handler, logs `Handling message.` at Info with `attempt`, tracing fields and `tag`/`keys`/`messageGroup` (never the raw body). On handler success, a failed Ack logs ERROR and completion logs a single Debug line. Because the SDK's `Ack` can return `nil` for some non-OK broker statuses, logs do not claim broker confirmation
   - Built-in classifier: `BizErrorNonRetryableClassifier` (acks common non-retryable business status codes)
   - Empty batches, SDK `MESSAGE_NOT_FOUND`, and SDK `CODE=DEADLINE_EXCEEDED` text returned in under 100ms back off cancelably up to 100ms (counted from the start of `Receive`); polls that already took 100ms or more retry immediately. Go/gRPC `DeadlineExceeded` (including wrapped) and other receive errors keep the Warn + 3s backoff; context cancellation exits immediately
   - `Message.DeliveryAttempt` is populated only on consumed messages (1 on first delivery, `0` when the broker does not provide it) and is never sent on the wire. Bounded-retry logic must handle `0` explicitly so an unknown attempt never retries forever

5. **Producer Lifecycle**: Producers are managed centrally:
   - Synchronous, asynchronous, and delayed message sending
   - Producers registered via `RegisterProducer()` are managed globally
   - Graceful shutdown via `WaitStop()`; manual closure via `Close()` if needed

6. **Distributed Tracing**: Trace context is propagated automatically via message properties:
   - `x-trace-id`, `x-span-id`: OpenTelemetry trace/span IDs
   - `x-request-id`: Request ID from `BaseLogInfo`
   - Producer injects these from `context.Context`; consumer restores them so logs share the same correlation
