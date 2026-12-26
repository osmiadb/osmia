package logentry

// Appended is the sealed result of a Journal append when no error occurred.
type Appended interface {
	isAppended()
}

// Accepted reports that the Journal accepted the entry and assigned Ticket.
type Accepted struct {
	Ticket Ticket
}

func (Accepted) isAppended() {}

// Full reports that the Journal did not accept the entry because a gate limit
// is reached. Opened closes when room may be available, or when the Journal
// closes or fails.
type Full struct {
	Opened <-chan struct{}
}

func (Full) isAppended() {}
