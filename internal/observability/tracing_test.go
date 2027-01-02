package observability

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

const testTraceparent = "00-12c764fbea975a466be4a1fc7eaf0240-35168af91b91feee-01"

func TestTraceparentRoundTrip(t *testing.T) {
	ctx := ContextWithTraceparent(context.Background(), testTraceparent)
	if got := Traceparent(ctx); got != testTraceparent {
		t.Fatalf("traceparent = %q", got)
	}
	if got := Traceparent(ContextWithTraceparent(context.Background(), "bad")); got != "" {
		t.Fatalf("invalid traceparent gave %q", got)
	}
}

func TestLogsCarryTraceIDAndHideSecrets(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(newHandler(&out, "production", slog.LevelInfo))
	ctx := ContextWithTraceparent(context.Background(), testTraceparent)

	logger.InfoContext(ctx, "test",
		"password", "hunter2",
		"authorization", "Bearer abc.def",
		"error", errors.New("connect postgres://app:hunter3@db:5432/x failed, token=xyz"),
	)

	text := out.String()
	if !strings.Contains(text, `"trace_id":"12c764fbea975a466be4a1fc7eaf0240"`) {
		t.Errorf("trace_id missing: %s", text)
	}
	for _, secret := range []string{"hunter2", "hunter3", "abc.def", "xyz"} {
		if strings.Contains(text, secret) {
			t.Errorf("secret %q was logged: %s", secret, text)
		}
	}
}
