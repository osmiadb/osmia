package commithistory

import (
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func defectHistoryDropSkipsLimited() bool {
	return testport.Enabled && testport.Defect(testport.DefectHistoryDropSkipsLimited)
}

func scenePoolDropped() {
	if testport.Enabled {
		testport.Scene(testport.CommitHistoryPoolDropped)
	}
}

func sceneAgeEmptied() {
	if testport.Enabled {
		testport.Scene(testport.CommitHistoryAgeEmptied)
	}
}

func historyWindowOverride() time.Duration {
	if testport.Enabled {
		return testport.HistoryWindow(0)
	}
	return 0
}
