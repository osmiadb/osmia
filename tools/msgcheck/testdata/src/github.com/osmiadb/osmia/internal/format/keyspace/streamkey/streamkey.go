package streamkey

type ReceiptToken struct{ v uint64 }

func NewReceiptToken(v uint64) ReceiptToken { return ReceiptToken{v: v} }
func (t ReceiptToken) Raw() uint64          { return t.v }

type Receipt struct {
	ObjectID uint64
	Token    ReceiptToken
}
