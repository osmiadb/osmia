package helper

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func WrapConst(msg dberr.ConstMsg) error {
	return dberr.NewMsg(1, dberr.Const(msg))
}

func LogCount(n int64) error {
	return dberr.New(1, fmt.Sprintf("count %d", n))
}

func FailInternal(err error) error {
	return dberr.Internal(err)
}

func MakeBadErr(n int64) error {
	return fmt.Errorf("bad value %d", n)
}

func MakeSafeErr(v types.Value) error {
	_ = v
	return errors.New("constant safe error")
}
