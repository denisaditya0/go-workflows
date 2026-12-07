package postgres

import "testing"

func TestOptions_SSLMode(t *testing.T) {
	valid := []string{"", "disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
	for _, mode := range valid {
		o := &options{SSLMode: mode}
		if err := o.validate(); err != nil {
			t.Errorf("expected sslmode %q to be valid, got %v", mode, err)
		}
	}

	o := &options{}
	if got := o.sslMode(); got != "disable" {
		t.Errorf("default sslmode = %q, want disable", got)
	}

	o = &options{SSLMode: "prefer"}
	if got := o.sslMode(); got != "prefer" {
		t.Errorf("configured sslmode = %q, want prefer", got)
	}

	for _, mode := range []string{"furious", "require-full", "true"} {
		o := &options{SSLMode: mode}
		if err := o.validate(); err == nil {
			t.Errorf("expected sslmode %q to be rejected", mode)
		}
	}
}
