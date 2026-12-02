package backend

// TaskNotifier is implemented by backends that can signal when new work may be
// available, so workers can poll immediately instead of waiting for the next poll
// interval.
//
// It is advisory: workers still poll periodically as a fallback, and a signal may
// correspond to work that is not visible yet (e.g. a future timer). Backends that do
// not signal simply never send on the channel.
type TaskNotifier interface {
	// TaskReady returns a channel that receives coalesced signals when new work may
	// be available. The channel is never closed; a nil channel means notifications
	// are disabled.
	TaskReady() <-chan struct{}
}
