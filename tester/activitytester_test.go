package tester

import (
	"context"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/activity"
	"github.com/stretchr/testify/require"
)

func testActivitySum(ctx context.Context, a int, b int) (int, error) {
	activity.Logger(ctx).Debug("Activity is called", "a", a)

	return a + b, nil
}

func TestWithActivityTestState(t *testing.T) {
	ctx := WithActivityTestState(context.Background(), "activityID", "instanceID", nil)

	r, err := testActivitySum(ctx, 35, 12)
	require.Equal(t, 47, r)
	require.NoError(t, err)
}
