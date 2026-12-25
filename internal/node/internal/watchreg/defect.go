package watchreg

import "github.com/osmiadb/osmia/internal/testkit/testport"

func defectIgnoresFenceApply() bool {
	return testport.Enabled && testport.Defect(testport.DefectWatchIgnoresFenceApply)
}

func sceneShardApplied() {
	if testport.Enabled {
		testport.Scene(testport.WatchShardApplied)
	}
}

func sceneRefApplied() {
	if testport.Enabled {
		testport.Scene(testport.WatchRefApplied)
	}
}

func sceneFenceEvicted() {
	if testport.Enabled {
		testport.Scene(testport.WatchFenceEvicted)
	}
}
