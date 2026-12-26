//go:build !osmiatest

package codec

import "github.com/osmiadb/osmia/internal/format/rowvalue"

func cellSplitThreshold() int { return 0 }

func verifyCellDigest(_, _ []byte, _ rowvalue.Mark) error { return nil }
