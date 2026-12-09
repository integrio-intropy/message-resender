package servicebus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/go-logr/logr"
	"k8s.io/klog/v2"

	"github.com/integrio-intropy/message-resender/internal/broker"
	"github.com/integrio-intropy/message-resender/internal/cloudevent"
)

const (
	receiveTimeout = 10 * time.Second
	// releaseTimeout bounds abandoning held messages at the end of a run,
	// which also happens after the run's context is cancelled.
	releaseTimeout = 10 * time.Second
)

// messageReceiver abstracts the subset of *azservicebus.Receiver used by drain.
// *azservicebus.Receiver satisfies this interface.
type messageReceiver interface {
	ReceiveMessages(ctx context.Context, maxMessages int, options *azservicebus.ReceiveMessagesOptions) ([]*azservicebus.ReceivedMessage, error)
	CompleteMessage(ctx context.Context, message *azservicebus.ReceivedMessage, options *azservicebus.CompleteMessageOptions) error
	AbandonMessage(ctx context.Context, message *azservicebus.ReceivedMessage, options *azservicebus.AbandonMessageOptions) error
}

// messageSender abstracts the subset of *azservicebus.Sender used by drain.
// *azservicebus.Sender satisfies this interface.
type messageSender interface {
	SendMessage(ctx context.Context, message *azservicebus.Message, options *azservicebus.SendMessageOptions) error
}

// Broker implements broker.Broker for Azure Service Bus.
type Broker struct {
	client *azservicebus.Client
	logger logr.Logger
}

// New creates an Azure Service Bus broker. Exactly one of connStr or namespace
// must be non-empty.
//   - connStr: authenticates via connection string
//   - namespace: authenticates via DefaultAzureCredential (managed identity)
func New(connStr, namespace string, logger logr.Logger) (*Broker, error) {
	var client *azservicebus.Client
	var err error

	switch {
	case connStr != "":
		client, err = azservicebus.NewClientFromConnectionString(connStr, nil)
	case namespace != "":
		var cred *azidentity.DefaultAzureCredential
		cred, err = azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, fmt.Errorf("create Azure credential: %w", err)
		}
		client, err = azservicebus.NewClient(namespace, cred, nil)
	default:
		return nil, fmt.Errorf("either connection string or namespace is required")
	}

	if err != nil {
		return nil, fmt.Errorf("create ASB client: %w", err)
	}
	return &Broker{client: client, logger: logger}, nil
}

// Drain implements broker.Broker.
func (b *Broker) Drain(ctx context.Context, queue broker.QueueInfo, runStart time.Time) (broker.DrainResult, error) {
	if err := validatePolicy(queue); err != nil {
		return broker.DrainResult{}, err
	}
	entityName, subscriptionName := parseQueueName(queue.QueueName)
	park := queue.Retry.OnExhausted == broker.ExhaustedPark

	var receiver *azservicebus.Receiver
	var err error
	if subscriptionName == "" {
		receiver, err = b.client.NewReceiverForQueue(entityName, &azservicebus.ReceiverOptions{
			ReceiveMode: azservicebus.ReceiveModePeekLock,
			SubQueue:    azservicebus.SubQueueDeadLetter,
		})
	} else {
		receiver, err = b.client.NewReceiverForSubscription(entityName, subscriptionName, &azservicebus.ReceiverOptions{
			ReceiveMode: azservicebus.ReceiveModePeekLock,
			SubQueue:    azservicebus.SubQueueDeadLetter,
		})
	}
	if err != nil {
		return broker.DrainResult{}, fmt.Errorf("create DLQ receiver for %s: %w", queue.QueueName, err)
	}
	defer func() { _ = receiver.Close(ctx) }()

	sender, err := b.client.NewSender(entityName, nil)
	if err != nil {
		return broker.DrainResult{}, fmt.Errorf("create sender for %s: %w", entityName, err)
	}
	defer func() { _ = sender.Close(ctx) }()

	var parkingSender messageSender
	if park {
		ps, err := b.client.NewSender(queue.Retry.ParkingQueue, nil)
		if err != nil {
			return broker.DrainResult{}, fmt.Errorf("create sender for parking queue %s: %w", queue.Retry.ParkingQueue, err)
		}
		defer func() { _ = ps.Close(ctx) }()
		parkingSender = ps
	}

	ctx = logr.NewContext(ctx, b.logger)
	return drain(ctx, receiver, sender, parkingSender, queue.QueueName, queue.Retry, runStart)
}

// Close releases the ASB client connection.
func (b *Broker) Close() error {
	return b.client.Close(context.Background())
}

// validatePolicy rejects parking into the origin entity. For a topic
// subscription, parking into the topic would deliver the message to the
// subscription again.
func validatePolicy(queue broker.QueueInfo) error {
	entityName, _ := parseQueueName(queue.QueueName)
	if queue.Retry.OnExhausted == broker.ExhaustedPark && queue.Retry.ParkingQueue == entityName {
		return fmt.Errorf("%w: parking queue %s is the origin entity", broker.ErrInvalidPolicy, entityName)
	}
	return nil
}

// parseQueueName splits "topic/subscription" into its parts.
// If there is no "/", returns (queueName, "").
func parseQueueName(name string) (entity, subscription string) {
	if before, after, ok := strings.Cut(name, "/"); ok {
		return before, after
	}
	return name, ""
}

// drain runs the DLQ drain loop. Separated from Broker for unit testing
// with mock receiver/sender. The logger is extracted from ctx.
// parkingSender is only used, and only needs to be set, when retry parks
// exhausted messages.
func drain(
	ctx context.Context,
	receiver messageReceiver,
	sender messageSender,
	parkingSender messageSender,
	queueName string,
	retry broker.RetryPolicy,
	runStart time.Time,
) (broker.DrainResult, error) {
	var result broker.DrainResult
	log := logr.FromContextOrDiscard(ctx).WithValues("queue", queueName)

	// Exhausted messages left in the DLQ stay locked until the run ends, so
	// the receiver moves past them, and are then abandoned back to the DLQ.
	var held []*azservicebus.ReceivedMessage
	heldSeq := map[int64]bool{}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
		defer cancel()
		for _, msg := range held {
			if err := receiver.AbandonMessage(releaseCtx, msg, nil); err != nil {
				log.Error(err, "Failed to return exhausted message to DLQ")
			}
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			log.Info("Context cancelled, stopping drain")
			return result, nil
		}

		receiveCtx, cancel := context.WithTimeout(ctx, receiveTimeout)
		messages, err := receiver.ReceiveMessages(receiveCtx, 1, nil)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				log.Info("Context cancelled, stopping drain")
				return result, nil
			}
			if errors.Is(err, context.DeadlineExceeded) {
				log.V(1).Info("Receive timed out, no more messages available")
				break
			}
			return result, fmt.Errorf("receive from DLQ for %s: %w", queueName, err)
		}

		if len(messages) == 0 {
			break
		}

		for _, msg := range messages {
			if msg.EnqueuedTime == nil || !msg.EnqueuedTime.Truncate(time.Second).Before(runStart.Truncate(time.Second)) {
				result.Processed++
				log.Info("Reached message from current window, stopping",
					"enqueuedTime", klog.SafePtr(msg.EnqueuedTime), "runStart", runStart)
				// Under PeekLock, not completing returns the message to the DLQ.
				return result, nil
			}

			if !retry.Exhausted(msg.Body) {
				result.Processed++
				if err := sendAndComplete(ctx, receiver, sender, msg, cloudevent.MarkResend(msg.Body, retry.MaxRetries)); err != nil {
					log.Error(err, "Failed to resend message")
					result.Failed++
					continue
				}
				result.Succeeded++
				continue
			}

			// A held message is received again once its lock expires. Holding
			// it again would cycle through the exhausted messages without end,
			// so the run stops and later messages wait for the next run.
			if msg.SequenceNumber != nil && heldSeq[*msg.SequenceNumber] {
				log.Info("Received held exhausted message again, stopping")
				return result, nil
			}

			result.Exhausted++
			switch retry.OnExhausted {
			case broker.ExhaustedPark:
				result.Processed++
				if err := sendAndComplete(ctx, receiver, parkingSender, msg, msg.Body); err != nil {
					result.Failed++
					if ctx.Err() != nil {
						log.Info("Context cancelled, stopping drain")
						return result, nil
					}
					return result, fmt.Errorf("park message in %s: %w", retry.ParkingQueue, err)
				}
				result.Parked++
			case broker.ExhaustedDiscard:
				result.Processed++
				if err := receiver.CompleteMessage(ctx, msg, nil); err != nil {
					log.Error(err, "Failed to complete discarded message")
					result.Failed++
					continue
				}
				result.Discarded++
				log.Info("Discarded exhausted message", "messageId", msg.MessageID)
			default:
				held = append(held, msg)
				if msg.SequenceNumber != nil {
					heldSeq[*msg.SequenceNumber] = true
				}
			}
		}
	}

	return result, nil
}

// sendAndComplete sends msg with the given body and completes it in the DLQ.
// When sending fails, the message is left locked and returns to the DLQ.
func sendAndComplete(
	ctx context.Context,
	receiver messageReceiver,
	sender messageSender,
	msg *azservicebus.ReceivedMessage,
	body []byte,
) error {
	if err := sender.SendMessage(ctx, mapMessage(msg, body), nil); err != nil {
		return fmt.Errorf("send message: %w", err)
	}
	if err := receiver.CompleteMessage(ctx, msg, nil); err != nil {
		return fmt.Errorf("complete message: %w", err)
	}
	return nil
}

// mapMessage builds a new ASB message with the given body, preserving the
// original's properties.
func mapMessage(msg *azservicebus.ReceivedMessage, body []byte) *azservicebus.Message {
	return &azservicebus.Message{
		ApplicationProperties: msg.ApplicationProperties,
		Body:                  body,
		ContentType:           msg.ContentType,
		CorrelationID:         msg.CorrelationID,
		MessageID:             &msg.MessageID,
		PartitionKey:          msg.PartitionKey,
		ReplyTo:               msg.ReplyTo,
		ReplyToSessionID:      msg.ReplyToSessionID,
		SessionID:             msg.SessionID,
		Subject:               msg.Subject,
	}
}
