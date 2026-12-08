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

// --- mocks ---

type mockAcknowledger struct {
	acked  []uint64
	nacked []struct {
		tag     uint64
		requeue bool
	}
}

func (m *mockAcknowledger) Ack(tag uint64, _ bool) error {
	m.acked = append(m.acked, tag)
	return nil
}

func (m *mockAcknowledger) Nack(tag uint64, _ bool, requeue bool) error {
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
		ContentType: "application/json",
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
	return drain(context.Background(), getter, publisher, "products", "dlq-products", startTime)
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

	result, err := drain(ctx, getter, publisher, "products", "dlq-products", startTime)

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
	delivery.ContentType = "application/json"
	delivery.CorrelationId = "corr-123"
	delivery.MessageId = "msg-456"

	getter := &mockGetter{messages: []amqp.Delivery{delivery}}
	publisher := &mockPublisher{}

	_, _ = runDrain(getter, publisher, startTime)

	if len(publisher.published) != 1 {
		t.Fatalf("expected 1 published message")
	}
	pub := publisher.published[0]
	if pub.ContentType != "application/json" {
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

	result, err := drain(ctx, getter, publisher, "products", "dlq-products", startTime)

	if err != nil {
		t.Fatalf("expected nil error on context cancel, got %v", err)
	}
	if result.Processed != 0 {
		t.Errorf("expected 0 processed when context cancelled, got %d", result.Processed)
	}
}
