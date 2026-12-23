//go:build !osmiatest

package statemachine

func commitStage(CommitStage) {}

func snapshotCRCFileHook() {}

func holdDeliverHook() {}
