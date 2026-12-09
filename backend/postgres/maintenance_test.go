package postgres

import (
	"context"
	"testing"
)

func Test_PostgresBackend_MaintenanceLock(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	unlock, acquired, err := b.TryAcquireMaintenanceLock(ctx, "test")
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if !acquired {
		t.Fatal("expected first acquisition to succeed")
	}

	if _, acquired, err := b.TryAcquireMaintenanceLock(ctx, "test"); err != nil {
		t.Fatalf("second acquire: %v", err)
	} else if acquired {
		t.Fatal("expected second acquisition to fail while held")
	}

	unlock()

	unlock2, acquired, err := b.TryAcquireMaintenanceLock(ctx, "test")
	if err != nil {
		t.Fatalf("re-acquire: %v", err)
	}
	if !acquired {
		t.Fatal("expected acquisition after release")
	}
	unlock2()
}
