package broker

import (
	"context"
	"errors"
	"time"

	"github.com/integrio-intropy/message-resender/internal/cloudevent"
)

// ErrInvalidPolicy is returned by Drain when the queue configuration cannot
// be drained as given, e.g. a parking queue that is also the dead-letter
// queue.
var ErrInvalidPolicy = errors.New("invalid policy")

// ExhaustedAction is what happens to a message that has reached MaxRetries.
type ExhaustedAction string

const (
	// ExhaustedLeave leaves the message in the dead-letter queue.
	ExhaustedLeave ExhaustedAction = "Leave"
	// ExhaustedPark moves the message to the parking queue.
	ExhaustedPark ExhaustedAction = "Park"
	// ExhaustedDiscard removes the message from the dead-letter queue.
	ExhaustedDiscard ExhaustedAction = "Discard"
)

// RetryPolicy limits how many times a message is resent.
type RetryPolicy struct {
	// MaxRetries is the number of times a message is resent. 0 means no limit.
	MaxRetries int32
	// OnExhausted is what happens to a message that has reached MaxRetries.
	OnExhausted ExhaustedAction
	// ParkingQueue is the queue exhausted messages are moved to when
	// OnExhausted is ExhaustedPark.
	ParkingQueue string
}

// Exhausted reports whether body has reached MaxRetries. Only structured
// CloudEvents carry a resend count, so other bodies are never exhausted.
func (p RetryPolicy) Exhausted(body []byte) bool {
	if p.MaxRetries <= 0 {
		return false
	}
	count, ok := cloudevent.RetryCount(body)
	return ok && count >= int(p.MaxRetries)
}

// QueueInfo identifies a queue whose dead-letter queue should be drained.
type QueueInfo struct {
	// QueueName is the origin queue to republish messages to.
	QueueName string
	// DLQOverride, if non-empty, is used as the DLQ name directly,
	// bypassing the broker's default DLQ name derivation.
	DLQOverride string
	// Retry limits how many times a message is resent.
	Retry RetryPolicy
}

// DrainResult holds the outcome of a single drain run for one queue.
type DrainResult struct {
	// Processed counts messages taken from the DLQ and resent, parked or
	// discarded. Exhausted messages left in the DLQ are not counted.
	Processed int64
	Succeeded int64
	Failed    int64
	// Exhausted counts messages that had reached MaxRetries, whatever
	// happened to them.
	Exhausted int64
	// Parked and Discarded count exhausted messages moved to the parking
	// queue or removed. Exhausted - Parked - Discarded were left in the DLQ.
	Parked    int64
	Discarded int64
}

// Left returns the number of exhausted messages left in the DLQ.
func (r DrainResult) Left() int64 {
	return r.Exhausted - r.Parked - r.Discarded
}

// Broker abstracts a message broker capable of draining dead-letter queues.
type Broker interface {
	// Drain drains the dead-letter queue for the given queue, republishing
	// eligible messages to the origin queue. runStart is used for boundary
	// checks — messages dead-lettered at or after runStart are left in place.
	Drain(ctx context.Context, queue QueueInfo, runStart time.Time) (DrainResult, error)

	// Close releases broker resources (connections, channels, etc.).
	Close() error
}
