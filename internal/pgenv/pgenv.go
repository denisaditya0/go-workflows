// Package pgenv resolves local-development Postgres connection settings from
// the environment or the repository .env file, so that no credential has to be
// committed to the repository.
//
// Resolution order for each key: a non-empty POSTGRES_* environment variable,
// then the nearest .env file, then the built-in default. The .env search walks
// up from the current directory and stops at the module root (go.mod) or the
// filesystem root, so a .env outside the project is never picked up accidentally.
package pgenv

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Config holds connection settings for the local development Postgres.
type Config struct {
	Host string
	Port int
	User string
	// Password is "" when neither the environment nor a .env file sets one.
	// Callers decide what to do about that: executables use MustLoad to fail
	// fast with setup instructions, tests may fall back to legacy defaults.
	Password string
	// SSLMode is the resolved libpq sslmode. Empty means the caller should use the
	// same host-aware default as the Postgres backend: prefer for loopback, require
	// for remote hosts. Set POSTGRES_SSLMODE=disable for a local/trusted network.
	SSLMode string
}

// Load resolves the configuration. It never fails: invalid or missing values
// fall back to the defaults (Password has no default and stays "").
func Load() Config {
	env := loadDotEnv()

	get := func(key, def string) string {
		if v := os.Getenv(key); v != "" {
			return v
		}
		if v := env[key]; v != "" {
			return v
		}
		return def
	}

	port := 5432
	if raw := get("POSTGRES_PORT", ""); raw != "" {
		if p, err := strconv.Atoi(raw); err == nil && p > 0 && p <= 65535 {
			port = p
		}
	}

	return Config{
		Host:     get("POSTGRES_HOST", "localhost"),
		Port:     port,
		User:     get("POSTGRES_USER", "root"),
		Password: get("POSTGRES_PASSWORD", ""),
		SSLMode:  get("POSTGRES_SSLMODE", ""),
	}
}

// MustLoad is Load, but panics with setup instructions when no password is
// configured. It is intended for executables (samples, benchmarks) that cannot
// do anything without a database.
func MustLoad() Config {
	c := Load()
	if c.Password == "" {
		panic(fmt.Errorf("pgenv: POSTGRES_PASSWORD is not set\n\n" +
			"The samples and benchmarks need local Postgres credentials:\n" +
			"  1. cp .env.example .env\n" +
			"  2. set POSTGRES_PASSWORD in .env\n" +
			"  3. docker compose up -d\n\n" +
			"Alternatively export POSTGRES_PASSWORD in your environment."))
	}
	return c
}

// DSN returns a pgx keyword/value DSN for the given database. The sslmode is
// POSTGRES_SSLMODE when set; otherwise it follows the backend default: prefer
// for loopback (local Postgres often has no TLS) and require for remote hosts.
// Use POSTGRES_SSLMODE=disable explicitly when the network is already protected.
func (c Config) DSN(dbname string) string {
	return fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		c.Host, c.Port, c.User, c.Password, dbname, c.sslMode())
}

func (c Config) sslMode() string {
	if c.SSLMode != "" {
		return c.SSLMode
	}

	if isLoopback(c.Host) {
		return "prefer"
	}

	return "require"
}

func isLoopback(host string) bool {
	switch host {
	case "localhost", "127.0.0.1", "::1", "[::1]":
		return true
	}

	return strings.HasPrefix(host, "127.")
}

// loadDotEnv reads the nearest .env file by walking up from the current
// directory. The search stops at the first directory containing a .env file,
// at the module root (go.mod), or at the filesystem root — whichever comes
// first. It returns an empty map when no .env file is found; environment
// variables always take precedence over file values (12-factor).
func loadDotEnv() map[string]string {
	dir, err := os.Getwd()
	if err != nil {
		return nil
	}
	for {
		if data, err := os.ReadFile(filepath.Join(dir, ".env")); err == nil {
			return parseEnv(data)
		}
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return nil // module root reached without finding .env
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return nil // filesystem root
		}
		dir = parent
	}
}

// parseEnv parses simple KEY=VALUE lines: blank lines and # comments are
// skipped, surrounding whitespace is trimmed, and matching single or double
// quotes around the value are removed. Values are taken literally — no
// variable interpolation, matching docker compose's .env handling for the
// keys this package reads.
func parseEnv(data []byte) map[string]string {
	out := make(map[string]string)
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		if n := len(val); n >= 2 {
			if (val[0] == '"' && val[n-1] == '"') || (val[0] == '\'' && val[n-1] == '\'') {
				val = val[1 : n-1]
			}
		}
		out[key] = val
	}
	return out
}
