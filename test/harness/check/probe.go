package check

import (
	"fmt"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// ProbeOutcome holds the findings of one candidate execution of
// checkEntryAs without mutating TxChecker.
type ProbeOutcome struct {
	violations []history.Violation
	reads      []entryReadCheck
	pages      []entryPageCheck
	scenes     Scenes
	nowOrigins []history.Value
}

func (o *ProbeOutcome) addViolation(invariant, format string, args ...any) {
	o.violations = append(o.violations, history.Violation{
		Check:     history.CheckNameHistory,
		Invariant: invariant,
		Message:   fmt.Sprintf(format, args...),
	})
}

func (o ProbeOutcome) clean() bool {
	return len(o.violations) == 0
}

func (o *ProbeOutcome) addScene(name string, delta uint64) {
	if delta == 0 {
		return
	}
	if o.scenes == nil {
		o.scenes = Scenes{}
	}
	o.scenes[name] += delta
}

func (o *ProbeOutcome) addNowOrigin(v history.Value) {
	o.nowOrigins = append(o.nowOrigins, v)
}

func (c *TxChecker) commitProbe(lsn logentry.LSN, o ProbeOutcome) {
	c.violations = append(c.violations, o.violations...)
	c.entryReads = append(c.entryReads, o.reads...)
	c.entryPages = append(c.entryPages, o.pages...)
	if len(o.scenes) > 0 {
		if c.scenes == nil {
			c.scenes = Scenes{}
		}
		for name, n := range o.scenes {
			c.scenes[name] += n
		}
	}
	if len(o.nowOrigins) > 0 {
		if c.nowOrigins == nil {
			c.nowOrigins = map[logentry.LSN][]history.Value{}
		}
		c.nowOrigins[lsn] = append(c.nowOrigins[lsn], o.nowOrigins...)
	}
}
