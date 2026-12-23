//go:build !osmiatest

package objstore

import (
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

func checkNetworkFault(Op, opt.Val[backupfmt.ObjectKey]) error { return nil }
