package pgenv

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDSNSSLMode(t *testing.T) {
	local := Config{Host: "localhost", Port: 5432, User: "root", Password: "pw"}
	require.Contains(t, local.DSN("wf"), "sslmode=prefer")

	remote := Config{Host: "db.internal", Port: 5432, User: "root", Password: "pw"}
	require.Contains(t, remote.DSN("wf"), "sslmode=require")

	explicit := Config{Host: "db.internal", Port: 5432, User: "root", Password: "pw", SSLMode: "disable"}
	require.Contains(t, explicit.DSN("wf"), "sslmode=disable")
}
