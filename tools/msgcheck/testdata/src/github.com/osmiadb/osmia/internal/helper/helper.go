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

func FailInternal(err error) error { // want FailInternal:"p0:safeCause r0:p0"
	return dberr.Internal(err)
}

func MakeBadErr(n int64) error { // want MakeBadErr:"r0:p0"
	return fmt.Errorf("bad value %d", n)
}

func MakeSafeErr(v types.Value) error { // want MakeSafeErr:"safeCause cleanReturn"
	_ = v
	return errors.New("constant safe error")
}

// Wide has 70 parameters, more than a word of bits holds. The parameter p65
// flows into a message, p66 into the result, and p67 into the cause of an
// error.
func Wide(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14, p15, p16, p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32, p33, p34, p35, p36, p37, p38, p39, p40, p41, p42, p43, p44, p45, p46, p47, p48, p49, p50, p51, p52, p53, p54, p55, p56, p57, p58, p59, p60, p61, p62, p63, p64, p65, p66, p67, p68, p69 int64) error { // want Wide:"p65:safeArg p67:safeCause r0:p66"
	_ = dberr.New(1, fmt.Sprintf("count %d", p65))
	_ = dberr.Internal(fmt.Errorf("value %d", p67))
	return fmt.Errorf("value %d", p66)
}
