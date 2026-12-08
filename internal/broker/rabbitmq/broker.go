package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/integrio-intropy/message-resender/internal/broker"
	"github.com/integrio-intropy/message-resender/internal/cloudevent"
)

// messageGetter fetches individual messages from a queue synchronously.
// *amqp.Channel satisfies this interface.
type messageGetter interface {
	Get(queue string, autoAck bool) (amqp.Delivery, bool, error)
}

// messagePublisher publishes a message to a queue and reports whether the
// broker accepted it. confirmingPublisher implements it.
type messagePublisher interface {
	Publish(ctx context.Context, queue string, msg amqp.Publishing) error
}

// publishTimeout bounds how long a publish waits for the broker's confirm,
// e.g. while a memory or disk alarm blocks publishing.
const publishTimeout = 30 * time.Second

// errNacked is returned when the broker rejects a published message, e.g.
// because the queue is full and configured with overflow reject-publish.
var errNacked = errors.New("rejected by broker")

// confirmingPublisher publishes with mandatory routing in confirm mode, so a
// message counts as published only once the broker has confirmed it and has
// not returned it as unroutable.
type confirmingPublisher struct {
	ch      *amqp.Channel
	returns chan amqp.Return
}

// newConfirmingPublisher puts ch into confirm mode and registers for returns.
func newConfirmingPublisher(ch *amqp.Channel) (*confirmingPublisher, error) {
	if err := ch.Confirm(false); err != nil {
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}
	// Messages are published one at a time, so one buffered return is enough.
	// The buffer is required: the client blocks while delivering a return.
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	return &confirmingPublisher{ch: ch, returns: returns}, nil
}

// Publish implements messagePublisher. The broker sends a return before the
// confirm for the same message, so once the confirm has arrived any return
// is already buffered and can be checked without waiting.
func (p *confirmingPublisher) Publish(ctx context.Context, queue string, msg amqp.Publishing) error {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()

	confirm, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false, msg)
	if err != nil {
		return fmt.Errorf("publish to %s: %w", queue, err)
	}
	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait for confirm from %s: %w", queue, err)
	}
	if !acked {
		return fmt.Errorf("publish to %s: %w", queue, errNacked)
	}

	select {
	case ret := <-p.returns:
		return fmt.Errorf("publish to %s: returned as unroutable: %d %s", queue, ret.ReplyCode, ret.ReplyText)
	default:
		return nil
	}
}

// Broker implements broker.Broker for RabbitMQ.
type Broker struct {
	dsn       string
	dlqPrefix string
	conn      *amqp.Connection
	mu        sync.Mutex
	logger    logr.Logger
}

// New creates a RabbitMQ broker and dials immediately to fail fast.
func New(dsn, dlqPrefix string, logger logr.Logger) (*Broker, error) {
	b := &Broker{
		dsn:       dsn,
		dlqPrefix: dlqPrefix,
		logger:    logger,
	}
	if err := b.dial(); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *Broker) dial() error {
	conn, err := amqp.Dial(b.dsn)
	if err != nil {
		return fmt.Errorf("dial RabbitMQ: %w", err)
	}
	b.conn = conn
	return nil
}

func (b *Broker) channel() (*amqp.Channel, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.conn == nil || b.conn.IsClosed() {
		if err := b.dial(); err != nil {
			return nil, err
		}
	}
	return b.conn.Channel()
}

// Drain implements broker.Broker.
func (b *Broker) Drain(ctx context.Context, queue broker.QueueInfo, runStart time.Time) (broker.DrainResult, error) {
	dlqName, err := b.dlqName(queue)
	if err != nil {
		return broker.DrainResult{}, err
	}

	ch, err := b.channel()
	if err != nil {
		return broker.DrainResult{}, fmt.Errorf("open channel for %s: %w", queue.QueueName, err)
	}
	defer func() { _ = ch.Close() }()

	publisher, err := newConfirmingPublisher(ch)
	if err != nil {
		return broker.DrainResult{}, fmt.Errorf("set up publisher for %s: %w", queue.QueueName, err)
	}

	ctx = logr.NewContext(ctx, b.logger)
	return drain(ctx, ch, publisher, queue.QueueName, dlqName, queue.Retry, runStart)
}

// dlqName returns the DLQ for queue: the override when set, and
// <dlqPrefix><queueName> otherwise. Parking into the DLQ would loop
// messages, so it is rejected as an invalid policy.
func (b *Broker) dlqName(queue broker.QueueInfo) (string, error) {
	dlqName := queue.DLQOverride
	if dlqName == "" {
		dlqName = b.dlqPrefix + queue.QueueName
	}
	if queue.Retry.OnExhausted == broker.ExhaustedPark && queue.Retry.ParkingQueue == dlqName {
		return "", fmt.Errorf("%w: parking queue %s is the DLQ", broker.ErrInvalidPolicy, dlqName)
	}
	return dlqName, nil
}

// Close releases the AMQP connection.
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.conn != nil && !b.conn.IsClosed() {
		return b.conn.Close()
	}
	return nil
}

// drain runs the DLQ drain loop. Separated from Broker for unit testing
// with mock getter/publisher. The logger is extracted from ctx.
//
// A failed publish stops the run with an error: the message is requeued to
// the head of the DLQ, so continuing would fetch the same message again.
func drain(
	ctx context.Context,
	getter messageGetter,
	publisher messagePublisher,
	queueName, dlqName string,
	retry broker.RetryPolicy,
	runStart time.Time,
) (broker.DrainResult, error) {
	var result broker.DrainResult
	log := logr.FromContextOrDiscard(ctx).WithValues("queue", queueName, "dlq", dlqName)
	ctx = logr.NewContext(ctx, log)

	// Exhausted messages left in the DLQ stay unacked until the run ends, so
	// Get moves past them instead of returning them again.
	var held []amqp.Delivery
	defer func() {
		for _, msg := range held {
			if err := msg.Nack(false, true); err != nil {
				log.Error(err, "Failed to return exhausted message to DLQ")
			}
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			log.Info("Context cancelled, stopping drain")
			return result, nil
		}

		msg, ok, err := getter.Get(dlqName, false)
		if err != nil {
			return result, fmt.Errorf("get from %s: %w", dlqName, err)
		}
		if !ok {
			break
		}

		// A message without an x-death header was placed on the DLQ manually
		// and is republished without a boundary check.
		if deathTime, err := parseDeathTime(msg); err == nil &&
			!deathTime.Truncate(time.Second).Before(runStart.Truncate(time.Second)) {
			result.Processed++
			log.Info("Reached message from current window, stopping",
				"deathTime", deathTime, "runStart", runStart)
			_ = msg.Nack(false, true)
			break
		}

		if retry.Exhausted(msg.Body) {
			result.Exhausted++
			switch retry.OnExhausted {
			case broker.ExhaustedPark:
				result.Processed++
				err = publishAndAck(ctx, publisher, retry.ParkingQueue, msg, msg.Body)
				if err == nil {
					result.Parked++
				}
			case broker.ExhaustedDiscard:
				result.Processed++
				if err := msg.Ack(false); err != nil {
					log.Error(err, "Failed to ack discarded message")
				}
				result.Discarded++
				log.Info("Discarded exhausted message", "messageId", msg.MessageId)
			default:
				held = append(held, msg)
			}
		} else {
			result.Processed++
			err = publishAndAck(ctx, publisher, queueName, msg, cloudevent.MarkResend(msg.Body, retry.MaxRetries))
			if err == nil {
				result.Succeeded++
			}
		}

		if err != nil {
			result.Failed++
			if ctx.Err() != nil {
				log.Info("Context cancelled, stopping drain")
				return result, nil
			}
			return result, err
		}
	}

	return result, nil
}

// publishAndAck publishes msg with the given body to queue and acks it from
// the DLQ. On publish failure the message is nacked and requeued, and the
// error is returned.
func publishAndAck(
	ctx context.Context,
	publisher messagePublisher,
	queue string,
	msg amqp.Delivery,
	body []byte,
) error {
	err := publisher.Publish(ctx, queue, amqp.Publishing{
		// Headers intentionally omitted to strip x-death history.
		ContentType:     msg.ContentType,
		ContentEncoding: msg.ContentEncoding,
		DeliveryMode:    msg.DeliveryMode,
		Priority:        msg.Priority,
		CorrelationId:   msg.CorrelationId,
		ReplyTo:         msg.ReplyTo,
		Expiration:      msg.Expiration,
		MessageId:       msg.MessageId,
		Timestamp:       msg.Timestamp,
		Type:            msg.Type,
		UserId:          msg.UserId,
		AppId:           msg.AppId,
		Body:            body,
	})
	if err != nil {
		_ = msg.Nack(false, true)
		return err
	}

	if err := msg.Ack(false); err != nil {
		logr.FromContextOrDiscard(ctx).Error(err, "Failed to ack message")
	}
	return nil
}

func parseDeathTime(msg amqp.Delivery) (time.Time, error) {
	xDeath, ok := msg.Headers["x-death"].([]any)
	if !ok || len(xDeath) == 0 {
		return time.Time{}, fmt.Errorf("missing or invalid x-death header")
	}

	table, ok := xDeath[0].(amqp.Table)
	if !ok {
		return time.Time{}, fmt.Errorf("x-death entry is not a table")
	}

	t, ok := table["time"].(time.Time)
	if !ok {
		return time.Time{}, fmt.Errorf("x-death.time is missing or not a time.Time")
	}

	return t, nil
}
