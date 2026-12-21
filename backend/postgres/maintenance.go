package postgres

import (
	"context"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
)

var _ backend.MaintenanceLocker = (*postgresBackend)(nil)

// TryAcquireMaintenanceLock takes a session-scoped PostgreSQL advisory lock. The
// connection is held until unlock (or the session ends), so another replica sees
// the lock as taken.
func (pb *postgresBackend) TryAcquireMaintenanceLock(ctx context.Context, name string) (func(), bool, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	conn, err := pb.db.Conn(ctx)
	if err != nil {
		return nil, false, err
	}

	key := "go_workflows_maintenance:" + name

	var acquired bool
	if err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtext($1)::bigint)`, key).Scan(&acquired); err != nil {
		_ = conn.Close()
		return nil, false, err
	}
	if !acquired {
		_ = conn.Close()
		return nil, false, nil
	}

	release := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(ctx, `SELECT pg_advisory_unlock(hashtext($1)::bigint)`, key)
		_ = conn.Close()
	}

	return release, true, nil
}
