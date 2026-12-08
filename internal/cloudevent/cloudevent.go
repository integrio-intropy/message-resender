// Package cloudevent marks resent structured-mode JSON CloudEvents with the
// retrycount and lastretry extensions.
//
// message-resender owns both extensions and is their only writer:
//   - retrycount is a JSON integer counting how many times the event has been
//     resent from a dead-letter queue. Consumers read it to detect a retry.
//   - lastretry is the JSON boolean true on the final resend allowed by the
//     policy's maxRetries, and absent otherwise. It means message-resender
//     will not resend the event again; the broker may still redeliver it.
//
// Dapr only exposes extensions from the CloudEvent in the message body, not
// from broker headers or properties, so the extension is set in the body.
package cloudevent

import (
	"bytes"
	"encoding/json"
	"fmt"
)

const (
	// RetryCountExtension is the CloudEvent extension holding the number of
	// times an event has been resent. Extension names cannot contain
	// underscores.
	RetryCountExtension = "retrycount"

	// LastRetryExtension is the CloudEvent extension set to true on the final
	// resend.
	LastRetryExtension = "lastretry"

	specVersionAttribute = "specversion"
)

// RetryCount returns the retrycount extension of body. It reports false when
// body is not a structured JSON CloudEvent. A missing or non-integer value
// counts as 0; only message-resender writes the extension, so a non-integer
// value is never expected.
func RetryCount(body []byte) (int, bool) {
	event, ok := parse(body)
	if !ok {
		return 0, false
	}
	return retryCount(event), true
}

// MarkResend returns body with the retrycount extension set to one more than
// its current value (or 1 when absent) when body is a structured JSON
// CloudEvent, and body unchanged otherwise. lastretry is set to true when the
// new retrycount equals maxRetries, and removed otherwise; maxRetries <= 0
// means no limit. Other attributes and data are kept as-is, though key order
// and whitespace may change.
func MarkResend(body []byte, maxRetries int32) []byte {
	event, ok := parse(body)
	if !ok {
		return body
	}
	next := retryCount(event) + 1
	event[RetryCountExtension] = json.RawMessage(fmt.Sprint(next))
	if maxRetries > 0 && next == int(maxRetries) {
		event[LastRetryExtension] = json.RawMessage("true")
	} else {
		delete(event, LastRetryExtension)
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(event); err != nil {
		return body
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

func retryCount(event map[string]json.RawMessage) int {
	count := 0
	_ = json.Unmarshal(event[RetryCountExtension], &count)
	return count
}

// parse decodes body as a structured-mode JSON CloudEvent. It reports false
// when body is not a JSON object with a specversion attribute.
func parse(body []byte) (map[string]json.RawMessage, bool) {
	var event map[string]json.RawMessage
	if err := json.Unmarshal(body, &event); err != nil {
		return nil, false
	}
	if _, ok := event[specVersionAttribute]; !ok {
		return nil, false
	}
	return event, true
}
