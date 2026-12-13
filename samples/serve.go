package samples

import (
	"errors"
	"log"
	"net/http"
	"time"
)

// NewServer returns an HTTP server for the sample diagnostics UIs. The timeouts
// protect against slowloris-style attacks (the default http.Server has none).
//
// Prefer loopback addresses (127.0.0.1) for the diagnostics UI: it exposes
// workflow inputs/results and state-changing actions, and the muxes it serves
// are unauthenticated unless their Auth option is set.
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

// Serve starts an HTTP server on addr in the background with safe timeouts and
// returns it so callers can shut it down gracefully via srv.Shutdown.
func Serve(addr string, handler http.Handler) *http.Server {
	srv := NewServer(addr, handler)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("samples: http server on %s: %v", addr, err)
		}
	}()
	return srv
}
