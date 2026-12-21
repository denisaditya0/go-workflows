package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	retrybackoff "github.com/denisaditya0/go-workflows/v2/internal/backoff"
	pgxstdlib "github.com/jackc/pgx/v5/stdlib"
)

// taskReadyChannel is the NOTIFY channel fired by the 000011 triggers on
// pending_events and activities inserts. It must match the migration.
const taskReadyChannel = "go_workflows_task_ready"

// TaskNotificationsEnabled implements backend.TaskNotificationStatus without
// registering a subscriber.
func (pb *postgresBackend) TaskNotificationsEnabled() bool {
	return pb.options.TaskNotifications
}

// TaskReady implements backend.TaskNotifier. It returns nil when notifications are
// disabled so the worker can fall back to plain periodic polling (and skip
// notification-driven backoff tuning).
//
// Each call registers its own subscriber channel that the listener fans
// notifications out to, so concurrent workers (workflow + activity, each with
// multiple pollers) all wake up. With a single shared channel, one poller could
// consume a notification meant for a different worker type, which then slept out
// its full backoff interval despite new work being available.
func (pb *postgresBackend) TaskReady() <-chan struct{} {
	if !pb.options.TaskNotifications {
		return nil
	}

	pb.readyMu.Lock()
	defer pb.readyMu.Unlock()
	ch := make(chan struct{}, 1)
	pb.readySubs = append(pb.readySubs, ch)
	return ch
}

// startListener begins the LISTEN loop when task notifications are enabled.
func (pb *postgresBackend) startListener() {
	if !pb.options.TaskNotifications {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	pb.notifyCtx = ctx
	pb.notifyCancel = cancel

	go pb.listenLoop(ctx)
}

func (pb *postgresBackend) listenLoop(ctx context.Context) {
	logger := pb.options.Logger
	m := pb.options.Metrics
	policy := retrybackoff.Policy{Initial: time.Second, Max: 30 * time.Second}
	delay := policy.Start()

	for {
		err := pb.listenOnce(ctx)

		// Connection lost (or shutting down): record it as disconnected.
		m.Gauge(metrickeys.NotifyListenerConnected, metrics.Tags{}, 0)

		if ctx.Err() != nil || errors.Is(err, sql.ErrConnDone) {
			return
		}

		m.Counter(metrickeys.NotifyListenerReconnects, metrics.Tags{}, 1)
		logger.Warn("task notification listener disconnected; retrying", "error", err)

		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		}

		delay = policy.Next(delay)
	}
}

// listenOnce holds one connection, LISTENs, and forwards notifications to the ready
// channel until the connection fails or the context is canceled.
func (pb *postgresBackend) listenOnce(ctx context.Context) error {
	conn, err := pb.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "LISTEN "+taskReadyChannel); err != nil {
		return err
	}

	pb.options.Metrics.Gauge(metrickeys.NotifyListenerConnected, metrics.Tags{}, 1)

	// A reconnect may have missed notifications while the connection was down.
	// Wake every poller once so missed work is discovered immediately instead of
	// waiting out its rescan budget.
	pb.notifyReady()

	return conn.Raw(func(driverConn any) error {
		pgConn, ok := driverConn.(*pgxstdlib.Conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}

		for {
			if err := pgConn.Conn().PgConn().WaitForNotification(ctx); err != nil {
				return err
			}

			pb.notifyReady()
		}
	})
}

// notifyReady performs a non-blocking, coalescing send to every registered
// TaskReady subscriber: one pending signal per subscriber is enough to wake a
// poller, and subscribers that are mid-poll simply find the signal waiting.
func (pb *postgresBackend) notifyReady() {
	pb.readyMu.Lock()
	defer pb.readyMu.Unlock()
	for _, ch := range pb.readySubs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}
