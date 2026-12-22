package node

import (
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

var _ authz.UsageRecorder = (*Node)(nil)

// RegisterCatalogObserver subscribes obs to deduplicated monotonic
// ids.CatalogVersion notifications when Meta applies catalog changes or
// installs a snapshot.
func (n *Node) RegisterCatalogObserver(obs authz.CatalogObserver) {
	n.catObservers.Register(obs)
}

// RecordTokenUse records a static token usage timestamp in the node-local
// token usage tracker.
func (n *Node) RecordTokenUse(id ids.ObjectID, at time.Time) {
	n.tokenUsage.RecordTokenUse(id, at)
}

func (n *Node) loadMetaAuthSnapshot(ver logentry.LSN, scan catalog.Scan) (authz.Snapshot, error) {
	cv := n.catalogs.Take(ver)
	snap, err := cv.Auth(scan)
	n.catalogs.Release(cv)
	return snap, err
}

func (n *Node) notifyMetaCatalog(sh *shardUnit, prune bool) error {
	v, err := sh.machine.Views().View()
	if err != nil {
		return fmt.Errorf("open the catalog view of shard %q to notify auth catalog observers: %w", sh.id, err)
	}
	rawVer := v.CatalogVersion()
	snap, rerr := n.loadMetaAuthSnapshot(rawVer, v.Scan)
	cerr := v.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return err
	}
	n.notifyAuthObservers(snap, ids.CatalogVersion(rawVer), n.o.Clock.Now(), prune)
	return nil
}

func (n *Node) pruneMetaTokenUsage(sh *shardUnit) error {
	v, err := sh.machine.Views().View()
	if err != nil {
		return fmt.Errorf("open the catalog view of shard %q to prune token usage: %w", sh.id, err)
	}
	rawVer := v.CatalogVersion()
	snap, rerr := n.loadMetaAuthSnapshot(rawVer, v.Scan)
	cerr := v.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return err
	}
	n.pruneTokenUsage(snap)
	return nil
}

func (n *Node) notifyAuthObservers(snap authz.Snapshot, ver ids.CatalogVersion, now time.Time, prune bool) {
	if n.catObservers.Notify(snap, ver, now) && prune {
		n.pruneTokenUsage(snap)
	}
}

func (n *Node) pruneTokenUsage(snap authz.Snapshot) {
	n.tokenUsage.Prune(func(id ids.ObjectID) bool {
		_, ok := snap.TokenByID(id)
		return ok
	})
}
