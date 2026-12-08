//go:build osmiatest

package harness

import (
	"testing"
)

func TestColumnarMergeAndRewriteFaults(t *testing.T) {
	const seed = Seed(5)
	cases := []struct {
		name  string
		lives []serverLife
		scene string
	}{
		{"merge kill", planServerColumnarMergeKill(seed), SceneKillInColumnarMerge},
		{"merge write", planServerColumnarMergeWrite(seed), SceneStopOnColumnarMergeFailure},
		{"rewrite kill", planServerColumnarRewriteKill(seed), SceneKillInColumnarRewrite},
		{"rewrite write", planServerColumnarRewriteWrite(seed), SceneStopOnColumnarRewriteFailure},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := runServerFaultLives(t, serverRun{seed: seed, lives: c.lives})
			if res.Scenes[c.scene] == 0 {
				t.Errorf("%s counted scene %s 0 times (scenes=%v)", c.name, c.scene, res.Scenes)
			}
		})
	}
}

func TestStreamStoreFaults(t *testing.T) {
	const seed = Seed(5)
	cases := []struct {
		name  string
		lives []serverLife
		scene string
	}{
		{"foreground write/sync", planServerStreamWrite(seed), SceneStopOnStreamWriteFailure},
		{"compact kill", planServerStreamCompactKill(seed), SceneKillInStreamCompact},
		{"compact write/sync", planServerStreamCompactWrite(seed), SceneStopOnStreamCompactFailure},
		{"offline seg flip", planServerStreamFlip(seed), SceneStreamByteChanged},
		{"live read payload flip", planServerStreamReadFlip(seed), SceneStreamByteChanged},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := runServerFaultLives(t, serverRun{seed: seed, lives: c.lives})
			if res.Scenes[c.scene] == 0 {
				t.Errorf("%s counted scene %s 0 times (scenes=%v)", c.name, c.scene, res.Scenes)
			}
		})
	}
}
