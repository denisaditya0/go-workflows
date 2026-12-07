package diag

import "testing"

func TestClampPageSize(t *testing.T) {
	tests := []struct {
		name string
		in   int
		def  int
		want int
	}{
		{"negative uses default", -5, 25, 25},
		{"zero uses default", 0, 20, 20},
		{"within range", 50, 25, 50},
		{"at max", MaxPageSize, 25, MaxPageSize},
		{"over max clamps", MaxPageSize + 1, 25, MaxPageSize},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ClampPageSize(tt.in, tt.def); got != tt.want {
				t.Fatalf("ClampPageSize(%d, %d) = %d, want %d", tt.in, tt.def, got, tt.want)
			}
		})
	}
}
