package worker

import (
	"testing"
	"time"

	"order-service/internal/store/postgres"
)

func TestOutboxRecordPreservesCommandIdentityAndTracing(t *testing.T) {
	event := postgres.OutboxEvent{
		EventID: "6d00c7b2-2e42-410c-90fa-f7e4b82c038c",
		Key:     "c313ca98-80a9-440e-a34e-94a005c4bcf1",
		Topic:   "order.cancel_requested", MessageType: "order.cancel_requested",
		RequestID: "gateway-42", Traceparent: "00-12c764fbea975a466be4a1fc7eaf0240-35168af91b91feee-01",
	}
	record := outboxRecord(event)
	if record.Topic != event.Topic || string(record.Key) != event.Key {
		t.Fatalf("outbox record topic = %q, key = %q", record.Topic, record.Key)
	}
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if headers["x-event-id"] != event.EventID || headers["x-message-type"] != event.MessageType ||
		headers["x-request-id"] != event.RequestID || headers["traceparent"] != event.Traceparent {
		t.Fatalf("outbox headers = %v", headers)
	}
	for attempts, seconds := range map[int]int{1: 1, 2: 2, 5: 16, 7: 60, 100: 60} {
		if delay := outboxBackoff(attempts); delay != time.Duration(seconds)*time.Second {
			t.Errorf("backoff for %d attempts = %s", attempts, delay)
		}
	}
}
