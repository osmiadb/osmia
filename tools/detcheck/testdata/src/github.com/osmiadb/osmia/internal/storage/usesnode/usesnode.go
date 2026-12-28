// Package usesnode is a package of every rule that uses functions of
// packages outside everyRuleRoots.
package usesnode

import (
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/node"
)

func Sum(m map[string]int) int { // want Sum:"uses Ranges"
	return node.Ranges(m, nil) // want `uses .*node\.Ranges which the state machine ranges over no map`
}

func Spawns() { // want Spawns:"uses Bare"
	node.Bare() // want `uses .*node\.Bare which the state machine starts no goroutine`
}

func Background(ch, done chan struct{}) { // want Background:"uses UnallowedSelect"
	background.Allowed(ch, done)
	background.UnallowedSelect(ch, done) // want `uses .*background\.UnallowedSelect which the state machine has no select`
}
