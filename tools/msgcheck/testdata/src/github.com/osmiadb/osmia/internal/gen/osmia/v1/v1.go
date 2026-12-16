// Package osmiav1 is a stub of the package of the messages of the API.
package osmiav1

type Value struct {
	Kind isValue_Kind
}

type isValue_Kind interface{ isValue_Kind() }

type Value_Int64Value struct{ Int64Value int64 }

func (*Value_Int64Value) isValue_Kind() {}

type Value_BoolValue struct{ BoolValue bool }

func (*Value_BoolValue) isValue_Kind() {}

type Timestamp struct{ Seconds int64 }

func (t *Timestamp) GetSeconds() int64 { return t.Seconds }

type Value_TimestampValue struct{ TimestampValue *Timestamp }

func (*Value_TimestampValue) isValue_Kind() {}

func (x *Value) GetKind() isValue_Kind    { return x.Kind }
func (x *Value) GetInt64Value() int64     { return 0 }
func (x *Value) GetBoolValue() bool       { return false }
func (x *Value) GetFloat64Value() float64 { return 0 }

type DeliveredMessage struct {
	Payload     []byte
	OrderingKey string
}

func (x *DeliveredMessage) GetPayload() []byte { return x.Payload }

type ExtendRequest struct {
	Receipt string
}

func (x *ExtendRequest) GetReceipt() string { return x.Receipt }

type QueryRequest struct {
	Tag        string
	FenceToken string
}

func (x *QueryRequest) GetTag() string        { return x.Tag }
func (x *QueryRequest) GetFenceToken() string { return x.FenceToken }

type BeginTx struct{ FenceToken string }

func (x *BeginTx) GetFenceToken() string { return x.FenceToken }

type ExecuteTxRequest struct{ FenceToken string }

func (x *ExecuteTxRequest) GetFenceToken() string { return x.FenceToken }

type StartJobRequest struct{ FenceToken string }

func (x *StartJobRequest) GetFenceToken() string { return x.FenceToken }

type ControlJobRequest struct{ FenceToken string }

func (x *ControlJobRequest) GetFenceToken() string { return x.FenceToken }
