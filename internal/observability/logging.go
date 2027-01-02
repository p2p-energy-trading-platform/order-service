package observability

import (
	"context"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

const redacted = "[REDACTED]"

// sensitiveKeys are attribute names whose values are never written.
var sensitiveKeys = map[string]bool{
	"authorization": true, "cookie": true, "password": true, "secret": true,
	"token": true, "access_token": true, "refresh_token": true,
	"postgres_url": true, "database_url": true, "sasl_password": true,
	"payload": true,
}

// secretPatterns catch secrets inside free text, such as error messages.
var secretPatterns = []struct {
	pattern     *regexp.Regexp
	replacement string
}{
	{regexp.MustCompile(`(?i)bearer\s+[A-Za-z0-9._~+/=-]+`), "Bearer " + redacted},
	{regexp.MustCompile(`://[^/\s:@]+:[^/\s@]+@`), "://" + redacted + "@"},
	{regexp.MustCompile(`(?i)\b(password|token|secret)=[^\s&]+`), "${1}=" + redacted},
}

func SetupLogger(
	service string,
	environment string,
	level string,
) *slog.Logger {
	logger := slog.New(newHandler(os.Stdout, environment, parseLevel(level))).With(
		slog.String("service", service),
		slog.String("environment", environment),
	)

	slog.SetDefault(logger)

	return logger
}

func newHandler(out io.Writer, environment string, level slog.Level) slog.Handler {
	options := &slog.HandlerOptions{
		Level:       level,
		AddSource:   environment != "production",
		ReplaceAttr: redact,
	}

	// In local dev it shows readable log format while in production it will show json logs
	if environment == "development" || environment == "dev" || environment == "local" {
		return traceHandler{slog.NewTextHandler(out, options)}
	}
	return traceHandler{slog.NewJSONHandler(out, options)}
}

func redact(_ []string, attr slog.Attr) slog.Attr {
	if sensitiveKeys[strings.ToLower(attr.Key)] {
		return slog.String(attr.Key, redacted)
	}
	var text string
	switch value := attr.Value.Any().(type) {
	case string:
		text = value
	case error:
		text = value.Error()
	default:
		return attr
	}
	clean := text
	for _, secret := range secretPatterns {
		clean = secret.pattern.ReplaceAllString(clean, secret.replacement)
	}
	if clean != text {
		return slog.String(attr.Key, clean)
	}
	return attr
}

// traceHandler adds the trace and span IDs of the context to each record.
type traceHandler struct{ slog.Handler }

func (h traceHandler) Handle(ctx context.Context, record slog.Record) error {
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		record.AddAttrs(
			slog.String("trace_id", span.TraceID().String()),
			slog.String("span_id", span.SpanID().String()),
		)
	}
	return h.Handler.Handle(ctx, record)
}

func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traceHandler{h.Handler.WithAttrs(attrs)}
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{h.Handler.WithGroup(name)}
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	case "info":
		fallthrough
	default:
		return slog.LevelInfo
	}
}
