package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/denisaditya0/go-workflows/backend/metrics"
	"github.com/denisaditya0/go-workflows/internal/common/metrickeys"
	pgxstdlib "github.com/jackc/pgx/v5/stdlib"
)

// taskReadyChannel is the NOTIFY channel fired by the 000011 triggers on
// pending_events and activities inserts. It must match the migration.
const taskReadyChannel = "go_workflows_task_ready"

// TaskReady implements backend.TaskNotifier. It returns nil when notifications are
// disabled so the worker can fall back to plain periodic polling (and skip
// notification-driven backoff tuning).
func (pb *postgresBackend) TaskReady() <-chan struct{} {
	if !pb.options.TaskNotifications {
		return nil
	}
	return pb.ready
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
	backoff := time.Second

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
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}

		if backoff < 30*time.Second {
			backoff *= 2
		}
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

	return conn.Raw(func(driverConn any) error {
		pgConn, ok := driverConn.(*pgxstdlib.Conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}

		for {
			if err := pgConn.Conn().PgConn().WaitForNotification(ctx); err != nil {
				return err
			}

			// Coalesce: one pending signal is enough to wake a poller.
			select {
			case pb.ready <- struct{}{}:
			default:
			}
		}
	})
}
