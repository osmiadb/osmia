// Package usesnode is a package of every rule that uses a function of a
// package outside those trees.
package usesnode

import "github.com/osmiadb/osmia/internal/node"

func Sum(m map[string]int) int { // want Sum:"uses Ranges"
	return node.Ranges(m, nil) // want `uses .*node\.Ranges which the state machine ranges over no map`
}
