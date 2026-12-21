package schedulerengine

import (
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
)

func TestScheduledInstanceID(t *testing.T) {
	fire := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

	a := scheduledInstanceID("nightly", fire)
	b := scheduledInstanceID("nightly", fire)
	c := scheduledInstanceID("nightly", fire.Add(time.Minute))

	if a != b {
		t.Fatalf("instance ID is not deterministic: %q vs %q", a, b)
	}
	if a == c {
		t.Fatalf("instance ID should differ across fire times: %q", a)
	}

	longID := make([]byte, core.MaxScheduleIDLength)
	for i := range longID {
		longID[i] = 'a'
	}
	got := scheduledInstanceID(string(longID), fire)
	if len(got) > 256 {
		t.Fatalf("instance ID length %d exceeds 256", len(got))
	}
}
