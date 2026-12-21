package sync

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// foreignContext hides the cancelCtx key from parentCancelCtx while still
// exposing Done, like a context implementation from another package.
type foreignContext struct {
	Context
}

func (foreignContext) Value(any) any { return nil }

// TestWithCancelForeignParent verifies cancel propagation works when the parent
// is not one of this package's cancel contexts. The child used to panic with
// "not implemented"; now it subscribes to the parent's Done channel.
func TestWithCancelForeignParent(t *testing.T) {
	parent, cancelParent := WithCancel(Background())

	canceled := false
	cr := NewCoroutine(foreignContext{Context: parent}, func(ctx Context) error {
		child, _ := WithCancel(ctx)

		Select(
			ctx,
			Receive(child.Done(), func(Context, struct{}, bool) {
				canceled = true
			}),
		)

		return nil
	})

	cr.Execute()
	require.False(t, canceled)

	cancelParent()
	cr.Execute()

	require.True(t, canceled, "child must be canceled when a foreign parent's Done closes")
}

// TestWithCancelAlreadyCanceledForeignParent verifies the foreign-parent path
// also handles a parent that was canceled before the child was created.
func TestWithCancelAlreadyCanceledForeignParent(t *testing.T) {
	parent, cancelParent := WithCancel(Background())
	cancelParent()

	child, cancelChild := WithCancel(foreignContext{Context: parent})
	defer cancelChild()

	require.ErrorIs(t, child.Err(), Canceled)
}
