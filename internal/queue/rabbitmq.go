package queue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// MediaQueue carries image-processing jobs; MediaDLQ stores failed jobs.
	MediaQueue = "media.process"
	// MediaDLQ receives jobs that exhausted retries or failed permanently.
	MediaDLQ = "media.process.dlq"
	// MediaRetryQueue delays retried jobs via per-message TTL and dead-letters
	// them back to MediaQueue.
	MediaRetryQueue = "media.process.retry"
)

// Dial opens a RabbitMQ connection. Callers own the connection lifecycle.
func Dial(rawURL string) (*amqp.Connection, error) {
	conn, err := amqp.Dial(rawURL)
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
	}
	return conn, nil
}

// EnsureTopology declares the media queues, including the retry queue that
// dead-letters expired messages back to MediaQueue.
func EnsureTopology(ch *amqp.Channel) error {
	if _, err := ch.QueueDeclare(MediaQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue %s: %w", MediaQueue, err)
	}
	if _, err := ch.QueueDeclare(MediaDLQ, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue %s: %w", MediaDLQ, err)
	}
	if _, err := ch.QueueDeclare(MediaRetryQueue, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": MediaQueue,
	}); err != nil {
		return fmt.Errorf("declare queue %s: %w", MediaRetryQueue, err)
	}
	return nil
}

// QueueDepths inspects the named queues and returns their ready message counts.
func QueueDepths(conn *amqp.Connection, queues ...string) (map[string]int, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open queue inspect channel: %w", err)
	}
	defer func() { _ = ch.Close() }()
	depths := make(map[string]int, len(queues))
	for _, name := range queues {
		info, err := ch.QueueDeclarePassive(name, true, false, false, false, nil)
		if err != nil {
			return nil, fmt.Errorf("inspect queue %s: %w", name, err)
		}
		depths[name] = info.Messages
	}
	return depths, nil
}

// Publisher publishes durable JSON messages to media queues with broker
// confirms. It is safe for concurrent use.
type Publisher struct {
	mu sync.Mutex
	ch *amqp.Channel
}

// NewPublisher opens a confirm-mode channel and ensures the media topology.
func NewPublisher(conn *amqp.Connection) (*Publisher, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open publisher channel: %w", err)
	}
	if err := EnsureTopology(ch); err != nil {
		_ = ch.Close()
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}
	return &Publisher{ch: ch}, nil
}

// Close closes the underlying channel.
func (p *Publisher) Close() error {
	if p == nil || p.ch == nil {
		return nil
	}
	return p.ch.Close()
}

// PublishMedia publishes an image-processing job to media.process.
func (p *Publisher) PublishMedia(ctx context.Context, body []byte) error {
	return p.publish(ctx, MediaQueue, body, 0)
}

// PublishRetry publishes a retry job to media.process.retry with a per-message
// TTL; RabbitMQ dead-letters it back to media.process after the delay.
func (p *Publisher) PublishRetry(ctx context.Context, body []byte, delay time.Duration) error {
	return p.publish(ctx, MediaRetryQueue, body, delay)
}

// PublishDLQ publishes a failed job envelope to media.process.dlq.
func (p *Publisher) PublishDLQ(ctx context.Context, body []byte) error {
	return p.publish(ctx, MediaDLQ, body, 0)
}

func (p *Publisher) publish(ctx context.Context, routingKey string, body []byte, delay time.Duration) error {
	if p == nil || p.ch == nil {
		return errors.New("rabbitmq publisher is not configured")
	}
	msg := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	}
	if delay > 0 {
		if delay < time.Millisecond {
			delay = time.Millisecond
		}
		msg.Expiration = strconv.FormatInt(delay.Milliseconds(), 10)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	dc, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, "", routingKey, false, false, msg)
	if err != nil {
		return fmt.Errorf("publish to %s: %w", routingKey, err)
	}
	if dc == nil {
		return nil
	}
	acked, err := dc.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait publish confirm for %s: %w", routingKey, err)
	}
	if !acked {
		return fmt.Errorf("publish to %s was nacked", routingKey)
	}
	return nil
}
