package cloudevent

import (
	"encoding/json"
	"testing"
)

func decode(t *testing.T, body []byte) map[string]json.RawMessage {
	t.Helper()
	var event map[string]json.RawMessage
	if err := json.Unmarshal(body, &event); err != nil {
		t.Fatalf("expected JSON body, got %s: %v", body, err)
	}
	return event
}

func TestMarkResend_SetsRetryCount(t *testing.T) {
	body := []byte(`{"specversion":"1.0","id":"evt-1","source":"orders","type":"order.created","data":{"note":"a<b&c","amount":1.50}}`)

	event := decode(t, MarkResend(body, 0))

	if got := string(event[RetryCountExtension]); got != "1" {
		t.Errorf("expected retrycount=1, got %q", got)
	}
	if got := string(event["data"]); got != `{"note":"a<b&c","amount":1.50}` {
		t.Errorf("expected data preserved byte for byte, got %s", got)
	}
	for _, attr := range []string{"specversion", "id", "source", "type"} {
		if _, ok := event[attr]; !ok {
			t.Errorf("expected attribute %q preserved", attr)
		}
	}
}

func TestMarkResend_IncrementsRetryCount(t *testing.T) {
	body := []byte(`{"specversion":"1.0","id":"evt-1","retrycount":1}`)

	event := decode(t, MarkResend(body, 0))

	if got := string(event[RetryCountExtension]); got != "2" {
		t.Errorf("expected retrycount=2, got %q", got)
	}
}

func TestMarkResend_NonCloudEventBodyUnchanged(t *testing.T) {
	bodies := map[string][]byte{
		"plain JSON object": []byte(`{"id":1,  "name":"x"}`),
		"JSON array":        []byte(`[{"specversion":"1.0"}]`),
		"not JSON":          []byte(`<order id="1"/>`),
		"empty":             nil,
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			if got := MarkResend(body, 0); string(got) != string(body) {
				t.Errorf("expected body unchanged, got %s", got)
			}
		})
	}
}

func TestMarkResend_SetsLastRetryAtLimit(t *testing.T) {
	body := []byte(`{"specversion":"1.0","id":"evt-1","retrycount":2}`)

	event := decode(t, MarkResend(body, 3))

	if got := string(event[RetryCountExtension]); got != "3" {
		t.Errorf("expected retrycount=3, got %q", got)
	}
	if got := string(event[LastRetryExtension]); got != "true" {
		t.Errorf("expected lastretry=true, got %q", got)
	}
}

func TestMarkResend_RemovesLastRetryBelowLimit(t *testing.T) {
	// maxRetries was raised after the previous resend set lastretry.
	body := []byte(`{"specversion":"1.0","id":"evt-1","retrycount":3,"lastretry":true}`)

	event := decode(t, MarkResend(body, 5))

	if got := string(event[RetryCountExtension]); got != "4" {
		t.Errorf("expected retrycount=4, got %q", got)
	}
	if _, ok := event[LastRetryExtension]; ok {
		t.Errorf("expected lastretry removed, got %s", event[LastRetryExtension])
	}
}

func TestMarkResend_NoLastRetryWithoutLimit(t *testing.T) {
	body := []byte(`{"specversion":"1.0","id":"evt-1"}`)

	event := decode(t, MarkResend(body, 0))

	if _, ok := event[LastRetryExtension]; ok {
		t.Errorf("expected no lastretry without a limit, got %s", event[LastRetryExtension])
	}
}

func TestRetryCount(t *testing.T) {
	cases := map[string]struct {
		body      string
		wantCount int
		wantOK    bool
	}{
		"with retrycount":    {`{"specversion":"1.0","retrycount":4}`, 4, true},
		"without retrycount": {`{"specversion":"1.0"}`, 0, true},
		"not a CloudEvent":   {`{"retrycount":4}`, 0, false},
		"not JSON":           {`retrycount=4`, 0, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			count, ok := RetryCount([]byte(tc.body))
			if count != tc.wantCount || ok != tc.wantOK {
				t.Errorf("expected (%d, %t), got (%d, %t)", tc.wantCount, tc.wantOK, count, ok)
			}
		})
	}
}
