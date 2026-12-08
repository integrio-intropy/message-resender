package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/integrio-intropy/message-resender/internal/broker"
	"github.com/integrio-intropy/message-resender/internal/cloudevent"
)

const (
	jsonContentType = "application/json"
	parkingQueue    = "products-parked"
)

// --- mocks ---

type mockAcknowledger struct {
	ops    []string
	acked  []uint64
	nacked []struct {
		tag     uint64
		requeue bool
	}
}

func (m *mockAcknowledger) Ack(tag uint64, _ bool) error {
	m.ops = append(m.ops, fmt.Sprintf("ack:%d", tag))
	m.acked = append(m.acked, tag)
	return nil
}

func (m *mockAcknowledger) Nack(tag uint64, _ bool, requeue bool) error {
	m.ops = append(m.ops, fmt.Sprintf("nack:%d", tag))
	m.nacked = append(m.nacked, struct {
		tag     uint64
		requeue bool
	}{tag, requeue})
	return nil
}

func (m *mockAcknowledger) Reject(_ uint64, _ bool) error { return nil }

type mockGetter struct {
	messages []amqp.Delivery
	idx      int
	err      error
}

func (m *mockGetter) Get(_ string, _ bool) (amqp.Delivery, bool, error) {
	if m.err != nil {
		return amqp.Delivery{}, false, m.err
	}
	if m.idx >= len(m.messages) {
		return amqp.Delivery{}, false, nil
	}
	msg := m.messages[m.idx]
	m.idx++
	return msg, true, nil
}

type mockPublisher struct {
	published []amqp.Publishing
	queues    []string
	err       error
}

func (m *mockPublisher) Publish(_ context.Context, queue string, msg amqp.Publishing) error {
	m.queues = append(m.queues, queue)
	if m.err != nil {
		return m.err
	}
	m.published = append(m.published, msg)
	return nil
}

// cancellingPublisher simulates the reconcile context being cancelled while
// a publish waits for its confirm.
type cancellingPublisher struct {
	cancel context.CancelFunc
}

func (p *cancellingPublisher) Publish(ctx context.Context, _ string, _ amqp.Publishing) error {
	p.cancel()
	return ctx.Err()
}

// --- helpers ---

func makeDelivery(tag uint64, acker amqp.Acknowledger, deathTime time.Time, body []byte) amqp.Delivery {
	return amqp.Delivery{
		Acknowledger: acker,
		DeliveryTag:  tag,
		Headers: amqp.Table{
			"x-death": []any{
				amqp.Table{
					"time": deathTime,
				},
			},
		},
		Body:        body,
		ContentType: jsonContentType,
	}
}

func makeDeliveryNoXDeath(tag uint64, acker amqp.Acknowledger) amqp.Delivery {
	return amqp.Delivery{
		Acknowledger: acker,
		DeliveryTag:  tag,
		Headers:      amqp.Table{},
		Body:         []byte(`{}`),
	}
}

func runDrain(getter messageGetter, publisher messagePublisher, startTime time.Time) (broker.DrainResult, error) {
	return runDrainWithRetry(getter, publisher, broker.RetryPolicy{}, startTime)
}

func runDrainWithRetry(getter messageGetter, publisher messagePublisher, retry broker.RetryPolicy, startTime time.Time) (broker.DrainResult, error) {
	return drain(context.Background(), getter, publisher, "products", "dlq-products", retry, startTime)
}

// cloudEvent returns a structured CloudEvent body with the given retrycount.
func cloudEvent(retryCount int) []byte {
	return fmt.Appendf(nil, `{"specversion":"1.0","id":"evt-%d","retrycount":%d}`, retryCount, retryCount)
}

func decodeEvent(t *testing.T, body []byte) map[string]json.RawMessage {
	t.Helper()
	var event map[string]json.RawMessage
	if err := json.Unmarshal(body, &event); err != nil {
		t.Fatalf("expected JSON body, got %s: %v", body, err)
	}
	return event
}

// --- tests ---

func TestDrain_EmptyQueue(t *testing.T) {
	getter := &mockGetter{}
	publisher := &mockPublisher{}

	result, err := runDrain(getter, publisher, time.Now())

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Processed != 0 || result.Succeeded != 0 || result.Failed != 0 {
		t.Errorf("expected all zeros, got %+v", result)
	}
	if len(publisher.published) != 0 {
		t.Error("expected no messages published")
	}
}

func TestDrain_AllMessagesBeforeStartTime(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1}`)),
			makeDelivery(2, acker, startTime.Add(-5*time.Minute), []byte(`{"id":2}`)),
		},
	}
	publisher := &mockPublisher{}

	result, err := runDrain(getter, publisher, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Processed != 2 {
		t.Errorf("expected 2 processed, got %d", result.Processed)
	}
	if result.Succeeded != 2 {
		t.Errorf("expected 2 succeeded, got %d", result.Succeeded)
	}
	if result.Failed != 0 {
		t.Errorf("expected 0 failed, got %d", result.Failed)
	}
	if len(acker.acked) != 2 {
		t.Errorf("expected 2 acks, got %d", len(acker.acked))
	}
	if len(publisher.published) != 2 {
		t.Errorf("expected 2 published, got %d", len(publisher.published))
	}
}

func TestDrain_StopsAtBoundaryMessage(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1}`)),
			makeDelivery(2, acker, startTime, []byte(`{"id":2}`)),
			makeDelivery(3, acker, startTime.Add(-1*time.Minute), []byte(`{"id":3}`)),
		},
	}
	publisher := &mockPublisher{}

	result, err := runDrain(getter, publisher, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Processed != 2 {
		t.Errorf("expected 2 processed (1 success + 1 boundary), got %d", result.Processed)
	}
	if result.Succeeded != 1 {
		t.Errorf("expected 1 succeeded, got %d", result.Succeeded)
	}
	if len(acker.nacked) != 1 || !acker.nacked[0].requeue {
		t.Errorf("expected boundary message to be nacked with requeue=true, nacked=%+v", acker.nacked)
	}
	if len(publisher.published) != 1 {
		t.Errorf("expected 1 published, got %d", len(publisher.published))
	}
}

func TestDrain_PublishFailure_NacksAndStops(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1}`)),
			makeDelivery(2, acker, startTime.Add(-5*time.Minute), []byte(`{"id":2}`)),
		},
	}
	publishErr := errors.New("returned as unroutable")
	publisher := &mockPublisher{err: publishErr}

	result, err := runDrain(getter, publisher, startTime)

	if !errors.Is(err, publishErr) {
		t.Fatalf("expected publish error, got %v", err)
	}
	if result.Processed != 1 || result.Failed != 1 || result.Succeeded != 0 {
		t.Errorf("expected 1 processed, 1 failed, 0 succeeded, got %+v", result)
	}
	if len(acker.nacked) != 1 || !acker.nacked[0].requeue {
		t.Errorf("expected 1 nack with requeue=true, got %+v", acker.nacked)
	}
	if len(acker.acked) != 0 {
		t.Errorf("expected no acks, got %v", acker.acked)
	}
	if getter.idx != 1 {
		t.Errorf("expected drain to stop after the failed message, fetched %d", getter.idx)
	}
}

func TestDrain_PublishFailureAfterCancel_StopsGracefully(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1}`)),
		},
	}
	publisher := &cancellingPublisher{cancel: cancel}

	result, err := drain(ctx, getter, publisher, "products", "dlq-products", broker.RetryPolicy{}, startTime)

	if err != nil {
		t.Fatalf("expected nil error when context is cancelled during publish, got %v", err)
	}
	if result.Failed != 1 {
		t.Errorf("expected 1 failed, got %d", result.Failed)
	}
	if len(acker.nacked) != 1 || !acker.nacked[0].requeue {
		t.Errorf("expected 1 nack with requeue=true, got %+v", acker.nacked)
	}
}

func TestDrain_PublishesToOriginQueue(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1}`)),
		},
	}
	publisher := &mockPublisher{}

	_, _ = runDrain(getter, publisher, startTime)

	if len(publisher.queues) != 1 || publisher.queues[0] != "products" {
		t.Errorf("expected publish to products, got %v", publisher.queues)
	}
}

func TestDrain_MissingXDeath_RepublishesDirectly(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDeliveryNoXDeath(1, acker),
			makeDelivery(2, acker, startTime.Add(-5*time.Minute), []byte(`{"id":2}`)),
		},
	}
	publisher := &mockPublisher{}

	result, err := runDrain(getter, publisher, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Processed != 2 {
		t.Errorf("expected 2 processed, got %d", result.Processed)
	}
	if result.Succeeded != 2 {
		t.Errorf("expected 2 succeeded, got %d", result.Succeeded)
	}
	if len(acker.nacked) != 0 {
		t.Errorf("expected 0 nacks, got %d", len(acker.nacked))
	}
}

func TestDrain_GetError_ReturnsError(t *testing.T) {
	getter := &mockGetter{err: fmt.Errorf("channel closed")}
	publisher := &mockPublisher{}

	result, err := runDrain(getter, publisher, time.Now())

	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if result.Processed != 0 {
		t.Errorf("expected 0 processed on get error, got %d", result.Processed)
	}
	if len(publisher.published) != 0 {
		t.Error("expected no messages published on get error")
	}
}

func TestDrain_StripsHeaders(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1}`)),
		},
	}
	publisher := &mockPublisher{}

	_, _ = runDrain(getter, publisher, startTime)

	if len(publisher.published) != 1 {
		t.Fatalf("expected 1 published message")
	}
	if len(publisher.published[0].Headers) != 0 {
		t.Errorf("expected headers to be stripped, got %v", publisher.published[0].Headers)
	}
}

func TestDrain_PreservesMessageProperties(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	delivery := makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1}`))
	delivery.ContentType = jsonContentType
	delivery.CorrelationId = "corr-123"
	delivery.MessageId = "msg-456"

	getter := &mockGetter{messages: []amqp.Delivery{delivery}}
	publisher := &mockPublisher{}

	_, _ = runDrain(getter, publisher, startTime)

	if len(publisher.published) != 1 {
		t.Fatalf("expected 1 published message")
	}
	pub := publisher.published[0]
	if pub.ContentType != jsonContentType {
		t.Errorf("expected ContentType preserved, got %s", pub.ContentType)
	}
	if pub.CorrelationId != "corr-123" {
		t.Errorf("expected CorrelationId preserved, got %s", pub.CorrelationId)
	}
	if pub.MessageId != "msg-456" {
		t.Errorf("expected MessageId preserved, got %s", pub.MessageId)
	}
}

func TestDrain_SetsCloudEventRetryCount(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"specversion":"1.0","id":"evt-1","retrycount":1}`)),
		},
	}
	publisher := &mockPublisher{}

	_, _ = runDrain(getter, publisher, startTime)

	if len(publisher.published) != 1 {
		t.Fatalf("expected 1 published message")
	}
	var event map[string]json.RawMessage
	if err := json.Unmarshal(publisher.published[0].Body, &event); err != nil {
		t.Fatalf("expected JSON body, got %s: %v", publisher.published[0].Body, err)
	}
	if got := string(event[cloudevent.RetryCountExtension]); got != "2" {
		t.Errorf("expected retrycount=2, got %q", got)
	}
}

func TestDrain_NonCloudEventBodyUnchanged(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}

	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1,  "name":"x"}`)),
		},
	}
	publisher := &mockPublisher{}

	_, _ = runDrain(getter, publisher, startTime)

	if len(publisher.published) != 1 {
		t.Fatalf("expected 1 published message")
	}
	if got := string(publisher.published[0].Body); got != `{"id":1,  "name":"x"}` {
		t.Errorf("expected non-CloudEvent body unchanged, got %s", got)
	}
}

func TestDrain_ContextCancelled_StopsGracefully(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	startTime := time.Now()
	acker := &mockAcknowledger{}
	getter := &mockGetter{
		messages: []amqp.Delivery{
			makeDelivery(1, acker, startTime.Add(-10*time.Minute), []byte(`{"id":1}`)),
		},
	}
	publisher := &mockPublisher{}

	result, err := drain(ctx, getter, publisher, "products", "dlq-products", broker.RetryPolicy{}, startTime)

	if err != nil {
		t.Fatalf("expected nil error on context cancel, got %v", err)
	}
	if result.Processed != 0 {
		t.Errorf("expected 0 processed when context cancelled, got %d", result.Processed)
	}
}

func TestDrain_LastResendSetsLastRetry(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}
	getter := &mockGetter{messages: []amqp.Delivery{
		makeDelivery(1, acker, startTime.Add(-10*time.Minute), cloudEvent(2)),
	}}
	publisher := &mockPublisher{}

	_, err := runDrainWithRetry(getter, publisher, broker.RetryPolicy{MaxRetries: 3}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(publisher.published) != 1 {
		t.Fatalf("expected 1 published message, got %d", len(publisher.published))
	}
	event := decodeEvent(t, publisher.published[0].Body)
	if got := string(event[cloudevent.RetryCountExtension]); got != "3" {
		t.Errorf("expected retrycount=3, got %q", got)
	}
	if got := string(event[cloudevent.LastRetryExtension]); got != "true" {
		t.Errorf("expected lastretry=true, got %q", got)
	}
}

func TestDrain_ExhaustedLeave_HoldsUntilEndOfRun(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}
	getter := &mockGetter{messages: []amqp.Delivery{
		makeDelivery(1, acker, startTime.Add(-10*time.Minute), cloudEvent(3)),
		makeDelivery(2, acker, startTime.Add(-5*time.Minute), cloudEvent(1)),
	}}
	publisher := &mockPublisher{}

	result, err := runDrainWithRetry(getter, publisher,
		broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedLeave}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := broker.DrainResult{Processed: 1, Succeeded: 1, Exhausted: 1}
	if result != want {
		t.Errorf("expected %+v, got %+v", want, result)
	}
	if len(publisher.published) != 1 {
		t.Fatalf("expected only the non-exhausted message published, got %d", len(publisher.published))
	}
	// The exhausted message is requeued only after the rest of the DLQ.
	if got := fmt.Sprint(acker.ops); got != "[ack:2 nack:1]" {
		t.Errorf("expected [ack:2 nack:1], got %s", got)
	}
	if !acker.nacked[0].requeue {
		t.Error("expected exhausted message nacked with requeue=true")
	}
}

func TestDrain_ExhaustedLeave_ReleasedOnError(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}
	getter := &mockGetter{messages: []amqp.Delivery{
		makeDelivery(1, acker, startTime.Add(-10*time.Minute), cloudEvent(3)),
		makeDelivery(2, acker, startTime.Add(-5*time.Minute), cloudEvent(1)),
	}}
	publisher := &mockPublisher{err: errors.New("returned as unroutable")}

	_, err := runDrainWithRetry(getter, publisher, broker.RetryPolicy{MaxRetries: 3}, startTime)

	if err == nil {
		t.Fatal("expected publish error")
	}
	if got := fmt.Sprint(acker.ops); got != "[nack:2 nack:1]" {
		t.Errorf("expected [nack:2 nack:1], got %s", got)
	}
}

func TestDrain_ExhaustedPark_PublishesUnchangedToParkingQueue(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}
	body := cloudEvent(3)
	getter := &mockGetter{messages: []amqp.Delivery{
		makeDelivery(1, acker, startTime.Add(-10*time.Minute), body),
	}}
	publisher := &mockPublisher{}

	result, err := runDrainWithRetry(getter, publisher,
		broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedPark, ParkingQueue: parkingQueue}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := broker.DrainResult{Processed: 1, Exhausted: 1, Parked: 1}
	if result != want {
		t.Errorf("expected %+v, got %+v", want, result)
	}
	if len(publisher.queues) != 1 || publisher.queues[0] != parkingQueue {
		t.Errorf("expected publish to products-parked, got %v", publisher.queues)
	}
	if string(publisher.published[0].Body) != string(body) {
		t.Errorf("expected body unchanged, got %s", publisher.published[0].Body)
	}
	if len(acker.acked) != 1 {
		t.Errorf("expected parked message acked, got %v", acker.ops)
	}
}

func TestDrain_ExhaustedPark_FailureStops(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}
	getter := &mockGetter{messages: []amqp.Delivery{
		makeDelivery(1, acker, startTime.Add(-10*time.Minute), cloudEvent(3)),
		makeDelivery(2, acker, startTime.Add(-5*time.Minute), cloudEvent(1)),
	}}
	parkErr := errors.New("returned as unroutable")
	publisher := &mockPublisher{err: parkErr}

	result, err := runDrainWithRetry(getter, publisher,
		broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedPark, ParkingQueue: parkingQueue}, startTime)

	if !errors.Is(err, parkErr) {
		t.Fatalf("expected park error, got %v", err)
	}
	want := broker.DrainResult{Processed: 1, Failed: 1, Exhausted: 1}
	if result != want {
		t.Errorf("expected %+v, got %+v", want, result)
	}
	if got := fmt.Sprint(acker.ops); got != "[nack:1]" {
		t.Errorf("expected [nack:1], got %s", got)
	}
}

func TestDrain_ExhaustedDiscard_AcksWithoutPublishing(t *testing.T) {
	startTime := time.Now()
	acker := &mockAcknowledger{}
	getter := &mockGetter{messages: []amqp.Delivery{
		makeDelivery(1, acker, startTime.Add(-10*time.Minute), cloudEvent(4)),
	}}
	publisher := &mockPublisher{}

	result, err := runDrainWithRetry(getter, publisher,
		broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedDiscard}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := broker.DrainResult{Processed: 1, Exhausted: 1, Discarded: 1}
	if result != want {
		t.Errorf("expected %+v, got %+v", want, result)
	}
	if len(publisher.published) != 0 {
		t.Errorf("expected nothing published, got %d", len(publisher.published))
	}
	if got := fmt.Sprint(acker.ops); got != "[ack:1]" {
		t.Errorf("expected [ack:1], got %s", got)
	}
}

func TestDrain_NeverExhausted(t *testing.T) {
	cases := map[string]struct {
		body       []byte
		maxRetries int32
	}{
		"non-CloudEvent body": {[]byte(`{"id":1}`), 1},
		"no limit":            {cloudEvent(10), 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			startTime := time.Now()
			acker := &mockAcknowledger{}
			getter := &mockGetter{messages: []amqp.Delivery{
				makeDelivery(1, acker, startTime.Add(-10*time.Minute), tc.body),
			}}
			publisher := &mockPublisher{}

			result, err := runDrainWithRetry(getter, publisher,
				broker.RetryPolicy{MaxRetries: tc.maxRetries, OnExhausted: broker.ExhaustedDiscard}, startTime)

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result.Exhausted != 0 || result.Succeeded != 1 {
				t.Errorf("expected message resent, got %+v", result)
			}
		})
	}
}

func TestDLQName_RejectsParkingIntoDLQ(t *testing.T) {
	const queue = "orders"
	b := &Broker{dlqPrefix: "dlq-"}
	park := func(parkingQueue string) broker.RetryPolicy {
		return broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedPark, ParkingQueue: parkingQueue}
	}

	if _, err := b.dlqName(broker.QueueInfo{QueueName: queue, Retry: park("dlq-orders")}); !errors.Is(err, broker.ErrInvalidPolicy) {
		t.Errorf("expected ErrInvalidPolicy for derived DLQ, got %v", err)
	}
	if _, err := b.dlqName(broker.QueueInfo{QueueName: queue, DLQOverride: "orders.dead", Retry: park("orders.dead")}); !errors.Is(err, broker.ErrInvalidPolicy) {
		t.Errorf("expected ErrInvalidPolicy for DLQ override, got %v", err)
	}
	if name, err := b.dlqName(broker.QueueInfo{QueueName: queue, Retry: park("orders-parked")}); err != nil || name != "dlq-orders" {
		t.Errorf("expected dlq-orders, got %q, %v", name, err)
	}
}
