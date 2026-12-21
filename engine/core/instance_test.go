package core

import (
	"errors"
	"strings"
	"testing"
)

func Test_ValidateInstanceID(t *testing.T) {
	if err := ValidateInstanceID(""); err == nil {
		t.Fatal("expected error for empty instance ID")
	}

	if err := ValidateInstanceID("order-123"); err != nil {
		t.Fatalf("expected no error for normal instance ID, got %v", err)
	}

	atMax := strings.Repeat("a", MaxInstanceIDLength)
	if err := ValidateInstanceID(atMax); err != nil {
		t.Fatalf("expected no error at max length %d, got %v", MaxInstanceIDLength, err)
	}

	tooLong := strings.Repeat("a", MaxInstanceIDLength+1)
	err := ValidateInstanceID(tooLong)
	if err == nil {
		t.Fatal("expected error for over-length instance ID")
	}
	if !errors.Is(err, ErrInstanceIDTooLong) {
		t.Fatalf("expected ErrInstanceIDTooLong, got %v", err)
	}
}

func Test_ValidateWorkflowName(t *testing.T) {
	if err := ValidateWorkflowName(""); err == nil {
		t.Fatal("expected error for empty workflow name")
	}

	if err := ValidateWorkflowName("my-workflow"); err != nil {
		t.Fatalf("expected no error for normal workflow name, got %v", err)
	}

	atMax := strings.Repeat("a", MaxWorkflowNameLength)
	if err := ValidateWorkflowName(atMax); err != nil {
		t.Fatalf("expected no error at max length %d, got %v", MaxWorkflowNameLength, err)
	}

	tooLong := strings.Repeat("a", MaxWorkflowNameLength+1)
	err := ValidateWorkflowName(tooLong)
	if err == nil {
		t.Fatal("expected error for over-length workflow name")
	}
	if !errors.Is(err, ErrWorkflowNameTooLong) {
		t.Fatalf("expected ErrWorkflowNameTooLong, got %v", err)
	}
}

func Test_ValidateSignalName(t *testing.T) {
	if err := ValidateSignalName(""); err == nil {
		t.Fatal("expected error for empty signal name")
	}

	if err := ValidateSignalName("orders"); err != nil {
		t.Fatalf("expected no error for a normal signal name, got %v", err)
	}

	if err := ValidateSignalName(strings.Repeat("a", MaxSignalNameLength)); err != nil {
		t.Fatalf("expected no error at max length %d, got %v", MaxSignalNameLength, err)
	}

	err := ValidateSignalName(strings.Repeat("a", MaxSignalNameLength+1))
	if !errors.Is(err, ErrSignalNameTooLong) {
		t.Fatalf("expected ErrSignalNameTooLong, got %v", err)
	}
}

func Test_StorageLengthLimitsMatchSchema(t *testing.T) {
	// These constants mirror the Postgres column widths. Changing them must be
	// paired with a migration.
	if MaxWorkflowNameLength != 128 {
		t.Fatalf("MaxWorkflowNameLength = %d, want 128", MaxWorkflowNameLength)
	}
	if MaxExecutionIDLength != 128 {
		t.Fatalf("MaxExecutionIDLength = %d, want 128", MaxExecutionIDLength)
	}
	if MaxScheduleIDLength != 200 {
		t.Fatalf("MaxScheduleIDLength = %d, want 200", MaxScheduleIDLength)
	}
	if MaxInstanceIDLength != 256 {
		t.Fatalf("MaxInstanceIDLength = %d, want 256", MaxInstanceIDLength)
	}
}
