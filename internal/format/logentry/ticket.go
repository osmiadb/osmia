package logentry

// Term is the number of a term of leadership of a Journal. It grows at each
// new term. A Journal of one node has one term for as long as it runs.
type Term uint64

// Ticket names an entry from Append until the entry commits. Before a
// commit, an LSN alone does not name an entry: after a change of the
// leader, another entry can take the same LSN, and the same node can give
// one LSN to two entries. The term of the leader that received the entry
// and its LSN together name it. The zero Ticket names no entry.
type Ticket struct {
	term Term
	lsn  LSN
}

// NewTicket returns the Ticket of the entry that the leader of term received
// at lsn.
func NewTicket(term Term, lsn LSN) Ticket { return Ticket{term: term, lsn: lsn} }

// Term returns the term of the leader that received the entry.
func (t Ticket) Term() Term { return t.term }

// LSN returns the LSN that the entry got. The entry has this LSN when it
// commits.
func (t Ticket) LSN() LSN { return t.lsn }

// IsZero reports whether t is the zero Ticket.
func (t Ticket) IsZero() bool { return t == Ticket{} }
