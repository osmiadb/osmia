package node

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/node/internal/tokenuse"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// RegisterCatalogObserver subscribes obs to deduplicated monotonic
// ids.CatalogVersion notifications when Meta applies catalog changes or
// installs a snapshot.
func (n *Node) RegisterCatalogObserver(obs authz.CatalogObserver) {
	n.catObservers.Register(obs)
}

// TokenUsage returns the node-local static token usage tracker.
func (n *Node) TokenUsage() *tokenuse.Tracker {
	return n.tokenUsage
}

func (n *Node) notifyMetaCatalog(sh *shardUnit) error {
	v, err := sh.machine.Views().View()
	if err != nil {
		return fmt.Errorf("open the catalog view of shard %q to notify auth catalog observers: %w", sh.id, err)
	}
	ver := ids.CatalogVersion(v.CatalogVersion())
	live, rerr := readLiveTokenIDs(v.Scan)
	cerr := v.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return err
	}
	n.notifyAuthObservers(ver, live)
	return nil
}

func (n *Node) notifyAuthObservers(ver ids.CatalogVersion, live map[ids.ObjectID]struct{}) {
	if n.catObservers.Notify(ver) {
		n.tokenUsage.Prune(live)
	}
}

func readLiveTokenIDs(scan catalog.Scan) (map[ids.ObjectID]struct{}, error) {
	span := catalog.TokenSpan()
	live := map[ids.ObjectID]struct{}{}
	err := scan(span.Start, span.End, func(key, _ []byte) error {
		id, err := catalog.DecodeTokenKey(key)
		if err != nil {
			return err
		}
		live[id] = struct{}{}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return live, nil
}
