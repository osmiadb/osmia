package timeval

type Timestamp struct{}

func (t Timestamp) Micros() int64 { return 0 }

type Date struct{}

func (d Date) Days() int32 { return 0 }

type Interval struct{}

func (i Interval) Micros() int64 { return 0 }
