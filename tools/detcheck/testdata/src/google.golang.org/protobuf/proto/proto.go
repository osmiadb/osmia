package proto

type Message interface{}

func Marshal(m Message) ([]byte, error) { return nil, nil }

type MarshalOptions struct {
	Deterministic bool
}

func (o MarshalOptions) Marshal(m Message) ([]byte, error) { return nil, nil }

type MarshalInput struct{}
type MarshalOutput struct{}

func (o MarshalOptions) MarshalAppend(b []byte, m Message) ([]byte, error) { return b, nil }

func (o MarshalOptions) MarshalState(in MarshalInput) (MarshalOutput, error) {
	return MarshalOutput{}, nil
}
