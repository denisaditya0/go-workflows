package postgres

import "testing"

func Test_EscapeILIKE(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"plain", "plain"},
		{"100%", `100\%`},
		{"a_b", `a\_b`},
		{`path\to`, `path\\to`},
		{`%_\`, `\%\_\\`},
		{"", ""},
	}
	for _, tc := range cases {
		if got := escapeILIKE(tc.in); got != tc.want {
			t.Errorf("escapeILIKE(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
