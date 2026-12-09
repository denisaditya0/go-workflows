package backend

import "context"

// MaintenanceLocker is implemented by backends that can hold a database-wide lock
// for a maintenance job (e.g. retention cleanup) so only one replica runs it.
type MaintenanceLocker interface {
	// TryAcquireMaintenanceLock attempts to acquire the named lock. When acquired,
	// the returned function releases it; callers must call it.
	TryAcquireMaintenanceLock(ctx context.Context, name string) (unlock func(), acquired bool, err error)
}
