package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
)

func TestQctxAddsDeadline(t *testing.T) {
	pb := &postgresBackend{options: &options{Options: &engine.Options{QueryTimeout: 50 * time.Millisecond}}}

	ctx, cancel := pb.qctx(context.Background())
	defer cancel()

	deadline, ok := ctx.Deadline()
	require.True(t, ok, "qctx should add a deadline when the caller has none")
	remaining := time.Until(deadline)
	require.Greater(t, remaining, time.Duration(0))
	require.LessOrEqual(t, remaining, 50*time.Millisecond)
}

func TestQctxPreservesCallerDeadline(t *testing.T) {
	pb := &postgresBackend{options: &options{Options: &engine.Options{QueryTimeout: time.Hour}}}

	caller, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	want, _ := caller.Deadline()

	ctx, done := pb.qctx(caller)
	defer done()
	got, ok := ctx.Deadline()

	require.True(t, ok)
	require.Equal(t, want, got, "a caller deadline must never be replaced or extended")
}

func TestQctxDisabled(t *testing.T) {
	pb := &postgresBackend{options: &options{Options: &engine.Options{QueryTimeout: 0}}}

	ctx, cancel := pb.qctx(context.Background())
	defer cancel()
	_, ok := ctx.Deadline()
	require.False(t, ok, "QueryTimeout=0 restores unbounded operations")
}

// blockingDriver stands in for a Postgres that stops responding mid-query.
type blockingDriver struct{}

func (blockingDriver) Open(string) (driver.Conn, error) { return &blockingConn{}, nil }

type blockingConn struct{}

func (*blockingConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (*blockingConn) Close() error                        { return nil }
func (*blockingConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (*blockingConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	return &blockingTx{ctx: ctx}, nil
}
func (*blockingConn) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*blockingConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

type blockingTx struct{ ctx context.Context }

func (*blockingTx) Commit() error   { return nil }
func (*blockingTx) Rollback() error { return nil }

var blockingDriverSeq atomic.Int64

func TestQueryTimeoutReleasesStuckConnection(t *testing.T) {
	name := fmt.Sprintf("pgx-blocking-%d", blockingDriverSeq.Add(1))
	sql.Register(name, blockingDriver{})

	db, err := sql.Open(name, "")
	require.NoError(t, err)
	defer db.Close()

	b := NewPostgresBackendWithDB(db, WithBackendOptions(engine.WithQueryTimeout(50*time.Millisecond)))

	err = b.RemoveWorkflowInstance(context.Background(), core.NewWorkflowInstance("id", "execution"))
	require.Error(t, err)
	require.ErrorContains(t, err, context.DeadlineExceeded.Error())

	// The deferred cancel in qctx must have returned the connection to the pool.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && db.Stats().InUse != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	require.Equal(t, 0, db.Stats().InUse, "stuck query must release its pooled connection")
}
