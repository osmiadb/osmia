package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// ProbeOutcome holds the findings of one candidate execution of
// checkEntryAs without mutating TxChecker.
type ProbeOutcome = checkcore.ProbeOutcome

func (c *TxChecker) commitProbe(lsn logentry.LSN, o ProbeOutcome) {
	c.violations = append(c.violations, o.Violations()...)
	c.entryReads = append(c.entryReads, o.Reads()...)
	c.entryPages = append(c.entryPages, o.Pages()...)
	if sc := o.Scenes(); len(sc) > 0 {
		if c.scenes == nil {
			c.scenes = Scenes{}
		}
		for name, n := range sc {
			c.scenes[name] += n
		}
	}
	if origins := o.NowOrigins(); len(origins) > 0 {
		if c.nowOrigins == nil {
			c.nowOrigins = map[logentry.LSN][]history.Value{}
		}
		c.nowOrigins[lsn] = append(c.nowOrigins[lsn], origins...)
	}
}
