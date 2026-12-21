//go:build !osmiatest

package colbuild

import "github.com/osmiadb/osmia/internal/storage/statemachine"

func sealDefects(fill statemachine.RowFill) statemachine.RowFill { return fill }
