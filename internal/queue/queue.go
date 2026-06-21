// Package queue provides AMQP topology, publishing, and consumption
// for the asana-extractor service.
//
// Topology:
//
//	exchange "asana" (direct, durable)
//	  → routing key "user"    → queue "asana.users"    (x-dead-letter-exchange: asana.dlx)
//	  → routing key "project" → queue "asana.projects" (x-dead-letter-exchange: asana.dlx)
//
//	exchange "asana.dlx" (direct, durable)
//	  → routing key "user"    → queue "asana.users.dlq"
//	  → routing key "project" → queue "asana.projects.dlq"
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Topology constants.
const (
	ExchangeName  = "asana"
	DLXName       = "asana.dlx"
	QueueUsers    = "asana.users"
	QueueProjects = "asana.projects"
	DLQUsers      = "asana.users.dlq"
	DLQProjects   = "asana.projects.dlq"
	headerRetry   = "x-retry-count"
)

// ErrNonRetryable signals that a handler error should not be retried.
var ErrNonRetryable = errors.New("non-retryable")

// Event is the message type published to and consumed from the AMQP queues.
type Event struct {
	Type  string `json:"type"`   // "user" or "project"
	GID   string `json:"gid"`
	RunID string `json:"run_id"`
}

// queueRoutingKey maps a work queue name to its entity routing key.
func queueRoutingKey(queue string) string {
	switch queue {
	case QueueUsers:
		return "user"
	case QueueProjects:
		return "project"
	default:
		return ""
	}
}

// Setup declares the full AMQP topology. It is idempotent: re-declaring
// an exchange or queue with the same parameters is a no-op.
func Setup(ch *amqp.Channel) error {
	// Declare the main exchange.
	if err := ch.ExchangeDeclare(ExchangeName, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %q: %w", ExchangeName, err)
	}

	// Declare the dead-letter exchange.
	if err := ch.ExchangeDeclare(DLXName, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare DLX %q: %w", DLXName, err)
	}

	dlArgs := amqp.Table{"x-dead-letter-exchange": DLXName}

	// Work queues bound to the main exchange.
	workQueues := []struct {
		name string
		key  string
	}{
		{QueueUsers, "user"},
		{QueueProjects, "project"},
	}
	for _, q := range workQueues {
		if _, err := ch.QueueDeclare(q.name, true, false, false, false, dlArgs); err != nil {
			return fmt.Errorf("declare queue %q: %w", q.name, err)
		}
		if err := ch.QueueBind(q.name, q.key, ExchangeName, false, nil); err != nil {
			return fmt.Errorf("bind queue %q: %w", q.name, err)
		}
	}

	// Dead-letter queues bound to the DLX.
	dlqQueues := []struct {
		name string
		key  string
	}{
		{DLQUsers, "user"},
		{DLQProjects, "project"},
	}
	for _, q := range dlqQueues {
		if _, err := ch.QueueDeclare(q.name, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare DLQ %q: %w", q.name, err)
		}
		if err := ch.QueueBind(q.name, q.key, DLXName, false, nil); err != nil {
			return fmt.Errorf("bind DLQ %q: %w", q.name, err)
		}
	}

	return nil
}

// Publisher publishes Events to the AMQP exchange.
type Publisher struct {
	ch *amqp.Channel
}

// NewPublisher constructs a Publisher backed by the given channel.
func NewPublisher(ch *amqp.Channel) *Publisher {
	return &Publisher{ch: ch}
}

// Publish marshals e to JSON and publishes it as a persistent message to
// ExchangeName with routing key e.Type.
func (p *Publisher) Publish(ctx context.Context, e Event) error {
	body, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	return p.ch.PublishWithContext(ctx, ExchangeName, e.Type, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
}

// Consumer reads messages from a single named queue and dispatches them to a handler.
type Consumer struct {
	ch        *amqp.Channel
	queue     string
	prefetch  int
	retryMax  int
}

// NewConsumer constructs a Consumer for the given queue.
func NewConsumer(ch *amqp.Channel, queue string, prefetch, retryMax int) *Consumer {
	return &Consumer{ch: ch, queue: queue, prefetch: prefetch, retryMax: retryMax}
}

// Consume starts consuming messages from c.queue, calling handler for each valid Event.
//
// It returns nil when ctx is cancelled, and a non-nil error if the deliveries
// channel closes unexpectedly (signalling the caller should restart).
func (c *Consumer) Consume(ctx context.Context, handler func(context.Context, Event) error) error {
	if err := c.ch.Qos(c.prefetch, 0, false); err != nil {
		return fmt.Errorf("set QoS: %w", err)
	}

	deliveries, err := c.ch.Consume(c.queue, "", false /*autoAck*/, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume %q: %w", c.queue, err)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("deliveries channel closed for queue %q", c.queue)
			}
			c.handleDelivery(ctx, d, handler)
		}
	}
}

// handleDelivery processes a single AMQP delivery.
func (c *Consumer) handleDelivery(ctx context.Context, d amqp.Delivery, handler func(context.Context, Event) error) {
	routingKey := queueRoutingKey(c.queue)

	var e Event
	if err := json.Unmarshal(d.Body, &e); err != nil {
		// Malformed message — send to DLX and ack so it doesn't loop.
		_ = c.ch.PublishWithContext(ctx, DLXName, routingKey, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         d.Body,
		})
		_ = d.Ack(false)
		return
	}

	herr := handler(ctx, e)
	if herr == nil {
		_ = d.Ack(false)
		return
	}

	// Read retry count from headers (may be int32 or int64 from the broker).
	count := headerRetryCount(d.Headers)

	action, newCount := retryDecision(count, c.retryMax, herr)
	switch action {
	case "retry":
		// Small fixed delay, honouring context cancellation.
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			// On shutdown we leave the in-flight message unacked so the broker
			// redelivers it to another worker when this channel/connection closes;
			// do not republish or ack after a cancelled context.
			timer.Stop()
			return
		case <-timer.C:
		}

		headers := amqp.Table{headerRetry: int32(newCount)}
		_ = c.ch.PublishWithContext(ctx, ExchangeName, routingKey, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Headers:      headers,
			Body:         d.Body,
		})
		_ = d.Ack(false)

	case "dlq":
		_ = c.ch.PublishWithContext(ctx, DLXName, routingKey, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         d.Body,
		})
		_ = d.Ack(false)
	}
}

// headerRetryCount extracts the x-retry-count header from an AMQP table.
// It returns 0 if the header is absent or has an unexpected type.
func headerRetryCount(headers amqp.Table) int {
	if headers == nil {
		return 0
	}
	v, ok := headers[headerRetry]
	if !ok {
		return 0
	}
	switch n := v.(type) {
	case int32:
		return int(n)
	case int64:
		return int(n)
	case int:
		return n
	default:
		return 0
	}
}

// retryDecision decides what to do with a failed delivery.
//
// Returns ("retry", count+1) if the error is retryable and count < max.
// Returns ("dlq", count) otherwise (non-retryable or exhausted retries).
func retryDecision(count, max int, err error) (string, int) {
	if errors.Is(err, ErrNonRetryable) {
		return "dlq", count
	}
	if count < max {
		return "retry", count + 1
	}
	return "dlq", count
}
