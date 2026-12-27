//go:build !osmiatest

package codec

import "github.com/osmiadb/osmia/internal/format/rowvalue"

func cellSplitThreshold() int { return int(CellMinimum) }

func verifyCellDigest(_, _ []byte, _ rowvalue.Mark) error { return nil }
