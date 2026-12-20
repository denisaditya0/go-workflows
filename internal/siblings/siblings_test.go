package siblings

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRowsAreComplete(t *testing.T) {
	require.NotEmpty(t, Rows)

	for _, row := range Rows {
		require.NotEmpty(t, row.Contract)
		require.NotEmpty(t, row.Implementations, "contract %q has no implementation", row.Contract)

		for _, impl := range row.Implementations {
			require.NotEmpty(t, impl.Name, "contract %q has an unnamed implementation", row.Contract)
			require.NotEmpty(t, impl.Test, "contract %q/%q has no contract test", row.Contract, impl.Name)
		}
	}
}

func TestDocsMatrixIsCurrent(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	require.True(t, ok)

	root := filepath.Dir(filepath.Dir(filepath.Dir(file)))
	path := filepath.Join(root, "docs", "flow.md")

	data, err := os.ReadFile(path)
	require.NoError(t, err)

	current := string(data)
	require.Equal(t, current, Replace(current),
		"docs/flow.md sibling matrix is stale; run: go run ./internal/siblings/gen")
}
