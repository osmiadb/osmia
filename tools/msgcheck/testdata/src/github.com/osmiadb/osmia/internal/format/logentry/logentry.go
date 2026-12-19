package logentry

type EventText struct{ s string }

func NewEventText(s string) EventText { return EventText{s: s} }
func (t EventText) Raw() string       { return t.s }
func (t EventText) Len() int          { return len(t.s) }
func (t EventText) IsEmpty() bool     { return t.s == "" }

type EventBytes struct{ b []byte }

func NewEventBytes(b []byte) EventBytes { return EventBytes{b: b} }
func (p EventBytes) Bytes() []byte      { return p.b }
func (p EventBytes) Len() int           { return len(p.b) }
func (p EventBytes) IsEmpty() bool      { return len(p.b) == 0 }

type StreamHeader struct {
	Name  string
	Value EventText
}

type StreamEvent struct {
	OrderingKey EventText
	Name        EventText
	Headers     []StreamHeader
	Payload     EventBytes
}

func (StreamEvent) Size() uint64 { return 64 }
