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

func TestIncrementRetryCount_SetsRetryCount(t *testing.T) {
	body := []byte(`{"specversion":"1.0","id":"evt-1","source":"orders","type":"order.created","data":{"note":"a<b&c","amount":1.50}}`)

	event := decode(t, IncrementRetryCount(body))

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

func TestIncrementRetryCount_IncrementsRetryCount(t *testing.T) {
	body := []byte(`{"specversion":"1.0","id":"evt-1","retrycount":1}`)

	event := decode(t, IncrementRetryCount(body))

	if got := string(event[RetryCountExtension]); got != "2" {
		t.Errorf("expected retrycount=2, got %q", got)
	}
}

func TestIncrementRetryCount_NonCloudEventBodyUnchanged(t *testing.T) {
	bodies := map[string][]byte{
		"plain JSON object": []byte(`{"id":1,  "name":"x"}`),
		"JSON array":        []byte(`[{"specversion":"1.0"}]`),
		"not JSON":          []byte(`<order id="1"/>`),
		"empty":             nil,
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			if got := IncrementRetryCount(body); string(got) != string(body) {
				t.Errorf("expected body unchanged, got %s", got)
			}
		})
	}
}
