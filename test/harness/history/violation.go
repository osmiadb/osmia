package history

import "fmt"

// The checks that report violations.
const (
	CheckNameHistory  = "history"
	CheckNameReplay   = "replay"
	CheckNameState    = "state"
	CheckNameStop     = "stop"
	CheckNameColumnar = "columnar"
	CheckNameShards   = "shards"
	CheckNameOutput   = "output"
	CheckNameOnline   = "online"
	CheckNameSerial   = "serial"
	CheckNameEngine   = "engine"
	CheckNameBackup   = "backup"
)

// Violation is one violation that a checker found.
type Violation struct {
	// Check is the check that found the violation.
	Check string `json:"check"`
	// Invariant is the invariant that the violation breaks. It is empty for
	// a stop that the design does not define, and for an error with the code
	// INTERNAL, which count as violations of no single invariant, and for a
	// promise that no invariant names, such as the order of the values of
	// uuidv7().
	Invariant string `json:"invariant,omitempty"`
	// Message says what the checker found.
	Message string `json:"message"`
}

func (v Violation) String() string {
	if v.Invariant == "" {
		return fmt.Sprintf("%s check: %s", v.Check, v.Message)
	}
	return fmt.Sprintf("%s check, %s: %s", v.Check, v.Invariant, v.Message)
}
