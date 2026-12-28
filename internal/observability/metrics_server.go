package observability

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"
)

// MetricsServer serves /metrics on its own listener, apart from health checks.
type MetricsServer struct {
	server *http.Server
}

func NewMetricsServer(address string, handler http.Handler) *MetricsServer {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", handler)
	return &MetricsServer{server: &http.Server{
		Addr:              address,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}}
}

// Listen binds the address first, so a port conflict fails startup.
func (s *MetricsServer) Listen() (net.Listener, error) {
	listener, err := net.Listen("tcp", s.server.Addr)
	if err != nil {
		return nil, fmt.Errorf("listen metrics: %w", err)
	}
	return listener, nil
}

func (s *MetricsServer) Serve(listener net.Listener) error {
	if err := s.server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve metrics: %w", err)
	}
	return nil
}

func (s *MetricsServer) Shutdown(ctx context.Context) error { return s.server.Shutdown(ctx) }
