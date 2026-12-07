package proto

type Message interface{}

func Marshal(m Message) ([]byte, error) { return nil, nil }

type MarshalOptions struct {
	Deterministic bool
}

func (o MarshalOptions) Marshal(m Message) ([]byte, error) { return nil, nil }

func (o MarshalOptions) MarshalAppend(b []byte, m Message) ([]byte, error) { return b, nil }
