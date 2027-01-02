//go:build osmiatest

package harness

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
)

func TestStreamStoreFaults(t *testing.T) {
	const seed = Seed(5)
	cases := []struct {
		name   string
		lives  []serverLife
		scenes []string
	}{
		{"foreground write/sync", planServerStreamWrite(seed), []string{SceneStopOnStreamWriteFailure}},
		{"compact kill", planServerStreamCompactKill(seed), []string{SceneKillInStreamCompact}},
		{"event compact kill", planServerEventStreamCompactKill(seed), []string{SceneKillInStreamCompact, check.SceneStreamSegmentCompacted}},
		{"compact write/sync", planServerStreamCompactWrite(seed), []string{SceneStopOnStreamCompactFailure}},
		{"offline seg flip", planServerStreamFlip(seed), []string{SceneStreamByteChanged}},
		{"live read payload flip", planServerStreamReadFlip(seed), []string{SceneStreamByteChanged}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := runServerFaultLives(t, serverRun{seed: seed, lives: c.lives})
			for _, scene := range c.scenes {
				if res.Scenes[scene] == 0 {
					t.Errorf("%s counted scene %s 0 times (scenes=%v)", c.name, scene, res.Scenes)
				}
			}
		})
	}
}
