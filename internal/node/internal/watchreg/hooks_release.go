//go:build !osmiatest

package watchreg

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

type faultHooks struct{}

func (faultHooks) onBeforeRegisterLock(ids.ShardID, Pos) {}
func (faultHooks) onWaiterRegistered(ids.ShardID, Pos)   {}
func (faultHooks) onBeforeApplyLock(ids.ShardID, logentry.LSN) {
}
func (faultHooks) onBeforeRefApplyLock(logentry.LSN) {}
func (faultHooks) recordMatchVisits(int)             {}
