package helper

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func WrapConst(msg string) error { // want WrapConst:"p0:constMsg safeCause"
	return dberr.New(1, msg)
}

func LogCount(n int64) error { // want LogCount:"p0:safeArg safeCause"
	return dberr.New(1, fmt.Sprintf("count %d", n))
}

func FailInternal(err error) error { // want FailInternal:"p0:safeCause r0:1"
	return dberr.Internal(err)
}

func MakeBadErr(n int64) error { // want MakeBadErr:"r0:1"
	return fmt.Errorf("bad value %d", n)
}

func MakeSafeErr(v types.Value) error { // want MakeSafeErr:"safeCause cleanReturn"
	_ = v
	return errors.New("constant safe error")
}
