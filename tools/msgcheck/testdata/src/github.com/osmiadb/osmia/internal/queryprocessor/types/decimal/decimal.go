package decimal

type Decimal struct{}

func (d Decimal) Scale() int                               { return 0 }
func (d Decimal) IntegerDigits() int                       { return 0 }
func (d Decimal) Sign() int                                { return 0 }
func (d Decimal) Unscaled(scale int) (int64, uint64, bool) { return 0, 0, true }
