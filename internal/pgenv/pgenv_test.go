package pgenv

import (
	"os"
	"path/filepath"
	"testing"
)

// writeEnv creates an isolated module root with a .env file and runs fn with
// the working directory set there and all POSTGRES_* variables cleared, so
// tests never pick up the developer's real environment.
func writeEnv(t *testing.T, content string) {
	t.Helper()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module envtest\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if content != "" {
		if err := os.WriteFile(filepath.Join(dir, ".env"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	t.Chdir(dir)
	for _, key := range []string{"POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_PASSWORD"} {
		// Empty is treated as unset by Load, and t.Setenv restores the
		// original value after the test.
		t.Setenv(key, "")
	}
}

func Test_Load_FromDotEnv(t *testing.T) {
	writeEnv(t, "# local dev credentials\n"+
		"POSTGRES_PASSWORD=s3cret\n"+
		"POSTGRES_USER=app\n"+
		"POSTGRES_PORT=5433\n"+
		"POSTGRES_HOST=db.internal\n")

	cfg := Load()
	if cfg.Password != "s3cret" {
		t.Errorf("Password = %q, want %q", cfg.Password, "s3cret")
	}
	if cfg.User != "app" {
		t.Errorf("User = %q, want %q", cfg.User, "app")
	}
	if cfg.Port != 5433 {
		t.Errorf("Port = %d, want 5433", cfg.Port)
	}
	if cfg.Host != "db.internal" {
		t.Errorf("Host = %q, want %q", cfg.Host, "db.internal")
	}
}

func Test_Load_EnvVarOverridesDotEnv(t *testing.T) {
	writeEnv(t, "POSTGRES_PASSWORD=from-file\n")
	t.Setenv("POSTGRES_PASSWORD", "from-env")

	if got := Load().Password; got != "from-env" {
		t.Errorf("Password = %q, want env var to win with %q", got, "from-env")
	}
}

func Test_Load_Defaults(t *testing.T) {
	writeEnv(t, "")

	cfg := Load()
	if cfg.Host != "localhost" || cfg.Port != 5432 || cfg.User != "root" {
		t.Errorf("defaults = %s:%d user=%s, want localhost:5432 user=root", cfg.Host, cfg.Port, cfg.User)
	}
	if cfg.Password != "" {
		t.Errorf("Password = %q, want empty when unset", cfg.Password)
	}
}

func Test_Load_NoDotEnvAnywhere(t *testing.T) {
	// A temp dir with a go.mod but no .env must stop the upward search at the
	// module root and never read an .env from a parent of the module.
	parent := t.TempDir()
	if err := os.WriteFile(filepath.Join(parent, ".env"), []byte("POSTGRES_PASSWORD=outside-module\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	module := filepath.Join(parent, "module")
	if err := os.Mkdir(module, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(module, "go.mod"), []byte("module envtest\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(module)
	for _, key := range []string{"POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_PASSWORD"} {
		t.Setenv(key, "")
	}

	if got := Load().Password; got != "" {
		t.Errorf("Password = %q, want empty (search must stop at module root)", got)
	}
}

func Test_Load_QuotedAndCommentedValues(t *testing.T) {
	writeEnv(t, "# POSTGRES_PASSWORD=commented-out\n"+
		"POSTGRES_PASSWORD=\"quoted\"\n"+
		"POSTGRES_USER='single'\n"+
		"NOT_AN_ASSIGNMENT\n"+
		"POSTGRES_HOST = spaced \n")

	cfg := Load()
	if cfg.Password != "quoted" {
		t.Errorf("Password = %q, want %q", cfg.Password, "quoted")
	}
	if cfg.User != "single" {
		t.Errorf("User = %q, want %q", cfg.User, "single")
	}
	if cfg.Host != "spaced" {
		t.Errorf("Host = %q, want %q", cfg.Host, "spaced")
	}
}

func Test_MustLoad_PanicsWithoutPassword(t *testing.T) {
	writeEnv(t, "")

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("MustLoad did not panic without a password")
		}
		msg, ok := r.(error)
		if !ok || msg.Error() == "" {
			t.Fatalf("panic value = %v, want an error with setup instructions", r)
		}
	}()
	MustLoad()
}

func Test_DSN(t *testing.T) {
	cfg := Config{Host: "localhost", Port: 5432, User: "root", Password: "pw"}
	got := cfg.DSN("mydb")
	want := "host=localhost port=5432 user=root password=pw dbname=mydb sslmode=disable"
	if got != want {
		t.Errorf("DSN = %q, want %q", got, want)
	}
}
