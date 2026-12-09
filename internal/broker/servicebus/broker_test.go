package servicebus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"

	"github.com/integrio-intropy/message-resender/internal/broker"
	"github.com/integrio-intropy/message-resender/internal/cloudevent"
)

const testMessageID = "msg-1"

// --- mocks ---

type mockReceiver struct {
	batches     [][]*azservicebus.ReceivedMessage
	idx         int
	err         error
	completed   []*azservicebus.ReceivedMessage
	completeErr error
	abandoned   []*azservicebus.ReceivedMessage
}

func (m *mockReceiver) AbandonMessage(_ context.Context, msg *azservicebus.ReceivedMessage, _ *azservicebus.AbandonMessageOptions) error {
	m.abandoned = append(m.abandoned, msg)
	return nil
}

func (m *mockReceiver) ReceiveMessages(_ context.Context, _ int, _ *azservicebus.ReceiveMessagesOptions) ([]*azservicebus.ReceivedMessage, error) {
	if m.err != nil {
		return nil, m.err
	}
	if m.idx >= len(m.batches) {
		return nil, nil
	}
	batch := m.batches[m.idx]
	m.idx++
	return batch, nil
}

func (m *mockReceiver) CompleteMessage(_ context.Context, msg *azservicebus.ReceivedMessage, _ *azservicebus.CompleteMessageOptions) error {
	if m.completeErr != nil {
		return m.completeErr
	}
	m.completed = append(m.completed, msg)
	return nil
}

type mockSender struct {
	sent []*azservicebus.Message
	err  error
}

func (m *mockSender) SendMessage(_ context.Context, msg *azservicebus.Message, _ *azservicebus.SendMessageOptions) error {
	if m.err != nil {
		return m.err
	}
	m.sent = append(m.sent, msg)
	return nil
}

// --- helpers ---

func makeMessage(enqueuedTime time.Time, body []byte, msgID string) *azservicebus.ReceivedMessage {
	t := enqueuedTime
	return &azservicebus.ReceivedMessage{
		EnqueuedTime: &t,
		Body:         body,
		MessageID:    msgID,
	}
}

func runTestDrain(receiver messageReceiver, sender messageSender, startTime time.Time) (broker.DrainResult, error) {
	return drain(context.Background(), receiver, sender, nil, "test-queue", broker.RetryPolicy{}, startTime)
}

func runTestDrainWithRetry(receiver messageReceiver, sender, parkingSender messageSender, retry broker.RetryPolicy, startTime time.Time) (broker.DrainResult, error) {
	return drain(context.Background(), receiver, sender, parkingSender, "test-queue", retry, startTime)
}

// makeCloudEvent returns a DLQ message whose body is a structured CloudEvent
// with the given retrycount.
func makeCloudEvent(enqueuedTime time.Time, seq int64, retryCount int) *azservicebus.ReceivedMessage {
	msg := makeMessage(enqueuedTime,
		fmt.Appendf(nil, `{"specversion":"1.0","id":"evt-%d","retrycount":%d}`, seq, retryCount),
		fmt.Sprintf("msg-%d", seq))
	msg.SequenceNumber = &seq
	return msg
}

func batches(msgs ...*azservicebus.ReceivedMessage) [][]*azservicebus.ReceivedMessage {
	out := make([][]*azservicebus.ReceivedMessage, len(msgs))
	for i, msg := range msgs {
		out[i] = []*azservicebus.ReceivedMessage{msg}
	}
	return out
}

// --- tests ---

func TestDrain_EmptyQueue(t *testing.T) {
	receiver := &mockReceiver{}
	sender := &mockSender{}

	result, err := runTestDrain(receiver, sender, time.Now())

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Processed != 0 || result.Succeeded != 0 || result.Failed != 0 {
		t.Errorf("expected all zeros, got %+v", result)
	}
	if len(sender.sent) != 0 {
		t.Error("expected no messages sent")
	}
}

func TestDrain_AllMessagesBeforeStartTime(t *testing.T) {
	startTime := time.Now()

	receiver := &mockReceiver{
		batches: [][]*azservicebus.ReceivedMessage{
			{makeMessage(startTime.Add(-10*time.Minute), []byte(`{"id":1}`), testMessageID)},
			{makeMessage(startTime.Add(-5*time.Minute), []byte(`{"id":2}`), "msg-2")},
		},
	}
	sender := &mockSender{}

	result, err := runTestDrain(receiver, sender, startTime)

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
	if len(sender.sent) != 2 {
		t.Errorf("expected 2 sent, got %d", len(sender.sent))
	}
	if len(receiver.completed) != 2 {
		t.Errorf("expected 2 completed, got %d", len(receiver.completed))
	}
}

func TestDrain_StopsAtBoundaryMessage(t *testing.T) {
	startTime := time.Now()

	msg1 := makeMessage(startTime.Add(-10*time.Minute), []byte(`{"id":1}`), testMessageID)
	msg2 := makeMessage(startTime, []byte(`{"id":2}`), "msg-2")

	receiver := &mockReceiver{
		batches: [][]*azservicebus.ReceivedMessage{
			{msg1},
			{msg2},
		},
	}
	sender := &mockSender{}

	result, err := runTestDrain(receiver, sender, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Processed != 2 {
		t.Errorf("expected 2 processed (1 success + 1 boundary), got %d", result.Processed)
	}
	if result.Succeeded != 1 {
		t.Errorf("expected 1 succeeded, got %d", result.Succeeded)
	}
	if len(sender.sent) != 1 {
		t.Errorf("expected 1 sent, got %d", len(sender.sent))
	}
	// Boundary message should NOT be completed (PeekLock returns it to DLQ).
	if len(receiver.completed) != 1 {
		t.Errorf("expected 1 completed (only the first message), got %d", len(receiver.completed))
	}
}

func TestDrain_SendFailure_LeavesInDLQ(t *testing.T) {
	startTime := time.Now()

	receiver := &mockReceiver{
		batches: [][]*azservicebus.ReceivedMessage{
			{makeMessage(startTime.Add(-10*time.Minute), []byte(`{"id":1}`), testMessageID)},
			{makeMessage(startTime.Add(-5*time.Minute), []byte(`{"id":2}`), "msg-2")},
		},
	}
	sender := &mockSender{err: fmt.Errorf("service bus unavailable")}

	result, err := runTestDrain(receiver, sender, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Failed != 2 {
		t.Errorf("expected 2 failed, got %d", result.Failed)
	}
	if result.Succeeded != 0 {
		t.Errorf("expected 0 succeeded, got %d", result.Succeeded)
	}
	// Messages should NOT be completed — PeekLock will return them to DLQ.
	if len(receiver.completed) != 0 {
		t.Errorf("expected 0 completed on send failure, got %d", len(receiver.completed))
	}
}

func TestDrain_CompleteFailure_CountsAsFailed(t *testing.T) {
	startTime := time.Now()

	receiver := &mockReceiver{
		batches: [][]*azservicebus.ReceivedMessage{
			{makeMessage(startTime.Add(-10*time.Minute), []byte(`{"id":1}`), testMessageID)},
		},
		completeErr: fmt.Errorf("lock lost"),
	}
	sender := &mockSender{}

	result, err := runTestDrain(receiver, sender, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Processed != 1 {
		t.Errorf("expected 1 processed, got %d", result.Processed)
	}
	if result.Failed != 1 {
		t.Errorf("expected 1 failed, got %d", result.Failed)
	}
	if result.Succeeded != 0 {
		t.Errorf("expected 0 succeeded, got %d", result.Succeeded)
	}
	// Message was sent but not completed — it will reappear in DLQ next cycle.
	if len(sender.sent) != 1 {
		t.Errorf("expected 1 sent, got %d", len(sender.sent))
	}
}

func TestDrain_ReceiveError_ReturnsError(t *testing.T) {
	receiver := &mockReceiver{err: fmt.Errorf("connection reset")}
	sender := &mockSender{}

	result, err := runTestDrain(receiver, sender, time.Now())

	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if result.Processed != 0 {
		t.Errorf("expected 0 processed on receive error, got %d", result.Processed)
	}
	if len(sender.sent) != 0 {
		t.Error("expected no messages sent on receive error")
	}
}

func TestDrain_ContextCancelled_StopsGracefully(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	startTime := time.Now()
	receiver := &mockReceiver{
		batches: [][]*azservicebus.ReceivedMessage{
			{makeMessage(startTime.Add(-10*time.Minute), []byte(`{"id":1}`), testMessageID)},
		},
	}
	sender := &mockSender{}

	result, err := drain(ctx, receiver, sender, nil, "test-queue", broker.RetryPolicy{}, startTime)

	if err != nil {
		t.Fatalf("expected nil error on context cancel, got %v", err)
	}
	if result.Processed != 0 {
		t.Errorf("expected 0 processed when context cancelled, got %d", result.Processed)
	}
}

func TestDrain_PreservesMessageProperties(t *testing.T) {
	startTime := time.Now()

	contentType := "application/json"
	correlationID := "corr-123"
	partitionKey := "pk-1"
	replyTo := "reply-queue"
	replyToSessionID := "session-reply-1"
	sessionID := "session-1"
	subject := "test-subject"

	msg := makeMessage(startTime.Add(-10*time.Minute), []byte(`{"id":1}`), testMessageID)
	msg.ContentType = &contentType
	msg.CorrelationID = &correlationID
	msg.PartitionKey = &partitionKey
	msg.ReplyTo = &replyTo
	msg.ReplyToSessionID = &replyToSessionID
	msg.SessionID = &sessionID
	msg.Subject = &subject
	msg.ApplicationProperties = map[string]any{"custom-key": "custom-value"}

	receiver := &mockReceiver{
		batches: [][]*azservicebus.ReceivedMessage{{msg}},
	}
	sender := &mockSender{}

	_, _ = runTestDrain(receiver, sender, startTime)

	if len(sender.sent) != 1 {
		t.Fatalf("expected 1 sent message, got %d", len(sender.sent))
	}
	sent := sender.sent[0]

	if sent.ContentType == nil || *sent.ContentType != "application/json" {
		t.Errorf("expected ContentType preserved, got %v", sent.ContentType)
	}
	if sent.CorrelationID == nil || *sent.CorrelationID != "corr-123" {
		t.Errorf("expected CorrelationID preserved, got %v", sent.CorrelationID)
	}
	if sent.MessageID == nil || *sent.MessageID != testMessageID {
		t.Errorf("expected MessageID preserved, got %v", sent.MessageID)
	}
	if sent.PartitionKey == nil || *sent.PartitionKey != "pk-1" {
		t.Errorf("expected PartitionKey preserved, got %v", sent.PartitionKey)
	}
	if sent.ReplyTo == nil || *sent.ReplyTo != "reply-queue" {
		t.Errorf("expected ReplyTo preserved, got %v", sent.ReplyTo)
	}
	if sent.ReplyToSessionID == nil || *sent.ReplyToSessionID != "session-reply-1" {
		t.Errorf("expected ReplyToSessionID preserved, got %v", sent.ReplyToSessionID)
	}
	if sent.SessionID == nil || *sent.SessionID != "session-1" {
		t.Errorf("expected SessionID preserved, got %v", sent.SessionID)
	}
	if sent.Subject == nil || *sent.Subject != "test-subject" {
		t.Errorf("expected Subject preserved, got %v", sent.Subject)
	}
	// Custom app property should be preserved.
	if val, ok := sent.ApplicationProperties["custom-key"]; !ok || val != "custom-value" {
		t.Errorf("expected custom-key preserved, got %v", sent.ApplicationProperties)
	}
	if string(sent.Body) != `{"id":1}` {
		t.Errorf("expected non-CloudEvent body unchanged, got %s", sent.Body)
	}
}

func TestDrain_NilEnqueuedTime_StopsDrain(t *testing.T) {
	msg := &azservicebus.ReceivedMessage{
		EnqueuedTime: nil,
		Body:         []byte(`{"id":1}`),
		MessageID:    testMessageID,
	}

	receiver := &mockReceiver{
		batches: [][]*azservicebus.ReceivedMessage{{msg}},
	}
	sender := &mockSender{}

	result, err := runTestDrain(receiver, sender, time.Now())

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Processed != 1 {
		t.Errorf("expected 1 processed, got %d", result.Processed)
	}
	if result.Succeeded != 0 {
		t.Errorf("expected 0 succeeded (boundary), got %d", result.Succeeded)
	}
	if len(sender.sent) != 0 {
		t.Errorf("expected 0 sent, got %d", len(sender.sent))
	}
}

func TestParseQueueName_Queue(t *testing.T) {
	entity, sub := parseQueueName("orders")
	if entity != "orders" {
		t.Errorf("expected entity=orders, got %s", entity)
	}
	if sub != "" {
		t.Errorf("expected empty subscription, got %s", sub)
	}
}

func TestParseQueueName_TopicSubscription(t *testing.T) {
	entity, sub := parseQueueName("orders-topic/my-sub")
	if entity != "orders-topic" {
		t.Errorf("expected entity=orders-topic, got %s", entity)
	}
	if sub != "my-sub" {
		t.Errorf("expected subscription=my-sub, got %s", sub)
	}
}

func TestMapMessage_SetsCloudEventRetryCount(t *testing.T) {
	msg := &azservicebus.ReceivedMessage{
		Body:      []byte(`{"specversion":"1.0","id":"evt-1","retrycount":1}`),
		MessageID: testMessageID,
	}

	mapped := mapMessage(msg, cloudevent.MarkResend(msg.Body, 0))

	var event map[string]json.RawMessage
	if err := json.Unmarshal(mapped.Body, &event); err != nil {
		t.Fatalf("expected JSON body, got %s: %v", mapped.Body, err)
	}
	if got := string(event[cloudevent.RetryCountExtension]); got != "2" {
		t.Errorf("expected retrycount=2, got %q", got)
	}
}

func TestDrain_LastResendSetsLastRetry(t *testing.T) {
	startTime := time.Now()
	receiver := &mockReceiver{batches: batches(makeCloudEvent(startTime.Add(-10*time.Minute), 1, 2))}
	sender := &mockSender{}

	_, err := runTestDrainWithRetry(receiver, sender, nil, broker.RetryPolicy{MaxRetries: 3}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sender.sent) != 1 {
		t.Fatalf("expected 1 sent message, got %d", len(sender.sent))
	}
	var event map[string]json.RawMessage
	if err := json.Unmarshal(sender.sent[0].Body, &event); err != nil {
		t.Fatalf("expected JSON body, got %s: %v", sender.sent[0].Body, err)
	}
	if got := string(event[cloudevent.LastRetryExtension]); got != "true" {
		t.Errorf("expected lastretry=true, got %q", got)
	}
}

func TestDrain_ExhaustedLeave_AbandonsAtEndOfRun(t *testing.T) {
	startTime := time.Now()
	exhausted := makeCloudEvent(startTime.Add(-10*time.Minute), 1, 3)
	retryable := makeCloudEvent(startTime.Add(-5*time.Minute), 2, 1)
	receiver := &mockReceiver{batches: batches(exhausted, retryable)}
	sender := &mockSender{}

	result, err := runTestDrainWithRetry(receiver, sender, nil,
		broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedLeave}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := broker.DrainResult{Processed: 1, Succeeded: 1, Exhausted: 1}
	if result != want {
		t.Errorf("expected %+v, got %+v", want, result)
	}
	if len(receiver.completed) != 1 || receiver.completed[0] != retryable {
		t.Errorf("expected only the retryable message completed, got %v", receiver.completed)
	}
	if len(receiver.abandoned) != 1 || receiver.abandoned[0] != exhausted {
		t.Errorf("expected the exhausted message abandoned, got %v", receiver.abandoned)
	}
}

func TestDrain_ExhaustedLeave_StopsWhenHeldMessageReappears(t *testing.T) {
	startTime := time.Now()
	exhausted := makeCloudEvent(startTime.Add(-10*time.Minute), 1, 3)
	// The lock expired and the same message is received again.
	again := makeCloudEvent(startTime.Add(-10*time.Minute), 1, 3)
	never := makeCloudEvent(startTime.Add(-5*time.Minute), 2, 1)
	receiver := &mockReceiver{batches: batches(exhausted, again, never)}
	sender := &mockSender{}

	result, err := runTestDrainWithRetry(receiver, sender, nil, broker.RetryPolicy{MaxRetries: 3}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Exhausted != 1 {
		t.Errorf("expected the exhausted message counted once, got %+v", result)
	}
	if len(sender.sent) != 0 {
		t.Errorf("expected the run to stop before later messages, got %d sent", len(sender.sent))
	}
}

func TestDrain_ExhaustedPark_SendsUnchangedToParkingQueue(t *testing.T) {
	startTime := time.Now()
	msg := makeCloudEvent(startTime.Add(-10*time.Minute), 1, 3)
	receiver := &mockReceiver{batches: batches(msg)}
	sender := &mockSender{}
	parkingSender := &mockSender{}

	result, err := runTestDrainWithRetry(receiver, sender, parkingSender,
		broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedPark, ParkingQueue: "test-queue-parked"}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := broker.DrainResult{Processed: 1, Exhausted: 1, Parked: 1}
	if result != want {
		t.Errorf("expected %+v, got %+v", want, result)
	}
	if len(sender.sent) != 0 {
		t.Errorf("expected nothing resent to the origin queue, got %d", len(sender.sent))
	}
	if len(parkingSender.sent) != 1 || string(parkingSender.sent[0].Body) != string(msg.Body) {
		t.Errorf("expected body sent unchanged to the parking queue, got %v", parkingSender.sent)
	}
	if len(receiver.completed) != 1 {
		t.Errorf("expected parked message completed, got %d", len(receiver.completed))
	}
}

func TestDrain_ExhaustedPark_FailureStops(t *testing.T) {
	startTime := time.Now()
	receiver := &mockReceiver{batches: batches(
		makeCloudEvent(startTime.Add(-10*time.Minute), 1, 3),
		makeCloudEvent(startTime.Add(-5*time.Minute), 2, 1),
	)}
	sender := &mockSender{}
	parkErr := errors.New("entity not found")
	parkingSender := &mockSender{err: parkErr}

	result, err := runTestDrainWithRetry(receiver, sender, parkingSender,
		broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedPark, ParkingQueue: "missing"}, startTime)

	if !errors.Is(err, parkErr) {
		t.Fatalf("expected park error, got %v", err)
	}
	want := broker.DrainResult{Processed: 1, Failed: 1, Exhausted: 1}
	if result != want {
		t.Errorf("expected %+v, got %+v", want, result)
	}
	if len(receiver.completed) != 0 || len(sender.sent) != 0 {
		t.Errorf("expected nothing completed or resent, got %d completed, %d sent", len(receiver.completed), len(sender.sent))
	}
}

func TestDrain_ExhaustedDiscard_CompletesWithoutSending(t *testing.T) {
	startTime := time.Now()
	receiver := &mockReceiver{batches: batches(makeCloudEvent(startTime.Add(-10*time.Minute), 1, 4))}
	sender := &mockSender{}

	result, err := runTestDrainWithRetry(receiver, sender, nil,
		broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedDiscard}, startTime)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := broker.DrainResult{Processed: 1, Exhausted: 1, Discarded: 1}
	if result != want {
		t.Errorf("expected %+v, got %+v", want, result)
	}
	if len(sender.sent) != 0 || len(receiver.completed) != 1 {
		t.Errorf("expected 0 sent and 1 completed, got %d sent, %d completed", len(sender.sent), len(receiver.completed))
	}
}

func TestValidatePolicy_RejectsParkingIntoOriginTopic(t *testing.T) {
	park := broker.RetryPolicy{MaxRetries: 3, OnExhausted: broker.ExhaustedPark, ParkingQueue: "orders-topic"}

	err := validatePolicy(broker.QueueInfo{QueueName: "orders-topic/processor", Retry: park})
	if !errors.Is(err, broker.ErrInvalidPolicy) {
		t.Errorf("expected ErrInvalidPolicy, got %v", err)
	}

	park.ParkingQueue = "orders-parked"
	if err := validatePolicy(broker.QueueInfo{QueueName: "orders-topic/processor", Retry: park}); err != nil {
		t.Errorf("expected valid policy, got %v", err)
	}
}
