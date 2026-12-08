package client

import "testing"

func TestClampListCount(t *testing.T) {
	tests := []struct {
		in   int
		want int
	}{
		{-1, defaultListCount},
		{0, defaultListCount},
		{25, 25},
		{maxListCount, maxListCount},
		{maxListCount + 1, maxListCount},
	}
	for _, tt := range tests {
		if got := clampListCount(tt.in); got != tt.want {
			t.Fatalf("clampListCount(%d) = %d, want %d", tt.in, got, tt.want)
		}
	}
}
