//go:build osmiatest

package engine

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestShadowCursorDefectKeepsShadowedItem(t *testing.T) {
	testport.SetDefect(testport.KVRewriteKeepsShadowedItem, true)
	t.Cleanup(func() { testport.SetDefect(testport.KVRewriteKeepsShadowedItem, false) })

	up := time.Hour
	o := options(vfs.NewMem(), testFixed(), nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)
	mustWrite(t, e, "", set("k1", "old"))
	mustFlush(t, e)
	oldFile := runNames(e.current(), 0)[0]
	mustWrite(t, e, "", set("k1", "new"))
	mustFlush(t, e)

	if err := runRewrite(e, oldFile); err != nil {
		t.Fatal(err)
	}
	if got := len(e.current().Runs(0)); got != 2 {
		t.Fatalf("with defect %s enabled, expected shadowed run kept (2 runs), got %d", testport.KVRewriteKeepsShadowedItem, got)
	}
}

func TestOldVersionRewrittenSceneEmittedOnVerifiedRewrite(t *testing.T) {
	before := testport.SceneCount(testport.KVOldVersionRewritten)
	var up time.Duration
	f := testFixed()
	o := options(vfs.NewMem(), f, nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)
	mustWrite(t, e, "", set("a", "1"))
	mustFlush(t, e)
	up = f.OldVersionRewriteStartAge
	if n := mustSteps(t, e); n != 1 {
		t.Fatalf("expected 1 Verified-triggered rewrite step, got %d", n)
	}
	if got := testport.SceneCount(testport.KVOldVersionRewritten) - before; got != 1 {
		t.Fatalf("scene %s count delta = %d, want 1", testport.KVOldVersionRewritten, got)
	}
}
