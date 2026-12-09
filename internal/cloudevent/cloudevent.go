// Package cloudevent marks resent structured-mode JSON CloudEvents with the
// retrycount extension.
//
// message-resender owns the retrycount extension: it is the only writer, and
// the value is always a JSON integer counting how many times the event has
// been resent from a dead-letter queue. Consumers read it to detect a retry.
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

	specVersionAttribute = "specversion"
)

// IncrementRetryCount returns body with the retrycount extension set to one
// more than its current value (or 1 when absent) when body is a structured
// JSON CloudEvent, and body unchanged otherwise. Other attributes and data
// are kept as-is, though key order and whitespace may change.
func IncrementRetryCount(body []byte) []byte {
	event, ok := parse(body)
	if !ok {
		return body
	}
	// A missing or non-integer value counts as 0. Only message-resender
	// writes the extension, so a non-integer value is never expected.
	retryCount := 0
	_ = json.Unmarshal(event[RetryCountExtension], &retryCount)
	event[RetryCountExtension] = json.RawMessage(fmt.Sprint(retryCount + 1))

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(event); err != nil {
		return body
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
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
