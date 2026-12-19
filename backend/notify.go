package backend

// TaskNotifier is implemented by backends that can signal when new work may be
// available, so workers can poll immediately instead of waiting for the next poll
// interval.
//
// It is advisory: workers still poll periodically as a fallback. A backend sends
// the signal when inserted work is claimable right away. Work that only becomes
// claimable later (a timer, a retry sleep, an expiring lease) is not signalled,
// because the wake-up would find nothing; it is reported as TaskClaim.NextDue on
// the next claim instead. Backends that do not signal simply never send on the
// channel.
type TaskNotifier interface {
	// TaskReady returns a channel that receives coalesced signals when new work may
	// be available. The channel is never closed; a nil channel means notifications
	// are disabled.
	TaskReady() <-chan struct{}
}

// TaskNotificationStatus is implemented by notifiers that can report whether
// notifications are enabled without registering a subscriber. Constructors use it
// to pick polling defaults; calling TaskReady just to check would leak one
// subscription per probe.
type TaskNotificationStatus interface {
	TaskNotificationsEnabled() bool
}
