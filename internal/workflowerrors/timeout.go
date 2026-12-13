package workflowerrors

// TimeoutError indicates that an activity did not complete within one of its
// configured timeouts. Timeouts are retryable by default; if every attempt
// times out, the last TimeoutError is returned to the workflow.
type TimeoutError struct {
	message    string
	stacktrace string
}

func (te *TimeoutError) Error() string {
	return te.message
}

func (te *TimeoutError) Stack() string {
	return te.stacktrace
}

// NewTimeoutError creates a timeout error for the given message.
func NewTimeoutError(msg string) *TimeoutError {
	return &TimeoutError{
		message:    msg,
		stacktrace: stack(3), // Skip NewTimeoutError and its immediate caller
	}
}
