package harness

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// compactServer is a compactSide that answers as a server whose Consumer
// c_work holds the events of pending, in their order, and makes a delivery
// for each credit. It refuses the ACK of each delivery whose number, from 0,
// late holds, as a server refuses the ACK of a delivery whose ack_wait
// passed, and then it delivers the event of that delivery again. It fails
// the test when the drive waits for a delivery that the server cannot make,
// because the drive would wait for ever.
type compactServer struct {
	t       *testing.T
	pending []string
	late    map[int]bool
	credits uint32
	// made is the number of the deliveries, and inProcess holds the number
	// and the event of each delivery that is in process, by its receipt.
	made       int
	subscribed bool
	inProcess  map[string]compactDelivery
	acked      []string
	closed     bool
	// waitErr, when it is not nil, is the error of each look at the events
	// that wait.
	waitErr error
}

type compactDelivery struct {
	n     int
	event string
}

func newCompactServer(t *testing.T, pending []string, late map[int]bool) *compactServer {
	return &compactServer{t: t, pending: pending, late: late, inProcess: map[string]compactDelivery{}}
}

func (s *compactServer) waiting(context.Context) (bool, error) {
	if s.waitErr != nil {
		return false, s.waitErr
	}
	return len(s.pending) > 0 || len(s.inProcess) > 0, nil
}

func (s *compactServer) send(req *osmiav1.ConsumeRequest) error {
	s.credits += req.GetCredit().GetCount()
	return nil
}

func (s *compactServer) receive() (*osmiav1.ConsumeResponse, error) {
	if !s.subscribed {
		s.subscribed = true
		return &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "public.c_work", MaxDeliver: 20}}}, nil
	}
	if s.credits == 0 || len(s.pending) == 0 {
		s.t.Fatalf("the drive waits for a delivery with %d credits and %d events that wait for a delivery, and no delivery comes", s.credits, len(s.pending))
	}
	ev := s.pending[0]
	s.pending, s.credits = s.pending[1:], s.credits-1
	receipt := fmt.Sprintf("receipt-%d", s.made)
	s.inProcess[receipt] = compactDelivery{n: s.made, event: ev}
	s.made++
	return &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Message{Message: &osmiav1.DeliveredMessage{Receipt: receipt, EventId: ev, MaxDeliver: 20}}}, nil
}

func (s *compactServer) settle(_ context.Context, a history.Settlement) (settleAnswer, error) {
	d, ok := s.inProcess[a.Receipt]
	delete(s.inProcess, a.Receipt)
	switch {
	case !ok:
		return settleAnswer{outcome: history.OK, reason: reasons.ReceiptInvalid.Reason()}, nil
	case s.late[d.n]:
		s.pending = append([]string{d.event}, s.pending...)
		return settleAnswer{outcome: history.OK, reason: reasons.ReceiptInvalid.Reason()}, nil
	}
	s.acked = append(s.acked, d.event)
	return settleAnswer{outcome: history.OK}, nil
}

func (s *compactServer) close() { s.closed = true }

// held returns the events of the deliveries in process.
func (s *compactServer) held() []string {
	var evs []string
	for _, d := range s.inProcess {
		evs = append(evs, d.event)
	}
	slices.Sort(evs)
	return evs
}

// TestCompactDriveAcksTwoEventsAfterALateAck runs the drive of a compaction
// against a server that refuses the ACK of the first delivery, as a server
// refuses an ACK that comes after the ack_wait of its delivery. The refused
// ACK deletes no event, so the drive ACKs the event again when it comes
// again, and then the next event, before it keeps a delivery in process.
func TestCompactDriveAcksTwoEventsAfterALateAck(t *testing.T) {
	s := newCompactServer(t, []string{"e0", "e1", "e2", "e3"}, map[int]bool{0: true})
	_, stuck, err := driveCompact(Context(t), s, 0, 0, &recorder{})
	if err != nil {
		t.Fatal(err)
	}
	if stuck {
		t.Error("the drive is stuck, and the server has events to deliver")
	}
	if want := []string{"e0", "e1"}; !slices.Equal(s.acked, want) {
		t.Errorf("the drive acknowledged the events %q, want %q", s.acked, want)
	}
	if want := []string{"e2"}; !slices.Equal(s.held(), want) {
		t.Errorf("the drive kept the deliveries of the events %q in process, want %q", s.held(), want)
	}
	if !s.closed {
		t.Error("the drive did not end its stream of Consume")
	}
}

// TestCompactDriveIsStuckWithoutEvents runs the drive of a compaction
// against a server whose Consumer has no event to deliver, as a server with
// a defect switch that loses the events of the Consumer has, and against one
// whose Consumer has one event. The drive waits for no delivery that cannot
// come, and reports that it is stuck.
func TestCompactDriveIsStuckWithoutEvents(t *testing.T) {
	for _, pending := range [][]string{nil, {"e0"}} {
		s := newCompactServer(t, pending, nil)
		_, stuck, err := driveCompact(Context(t), s, 0, 0, &recorder{})
		if err != nil {
			t.Fatal(err)
		}
		if !stuck {
			t.Errorf("with the events %q, the drive is not stuck, and it acknowledged only %q", pending, s.acked)
		}
		if !slices.Equal(s.acked, pending) {
			t.Errorf("the drive acknowledged the events %q, want %q", s.acked, pending)
		}
		if !s.closed {
			t.Error("the drive did not end its stream of Consume")
		}
	}
}

// TestCompactDriveEndsWithTheServer runs the drive of a compaction against a
// server that gives no answer to the look at the events that wait, as a
// server that ended gives, and against one whose answer the drive cannot
// read. The first ends the drive, which is not stuck, so that the caller
// checks the stop. The second is an error of the drive.
func TestCompactDriveEndsWithTheServer(t *testing.T) {
	s := newCompactServer(t, []string{"e0", "e1", "e2"}, nil)
	s.waitErr = fmt.Errorf("%w: the connection ended", errNoAnswer)
	_, stuck, err := driveCompact(Context(t), s, 0, 0, &recorder{})
	if err != nil || stuck {
		t.Errorf("the drive ended with the error %v and stuck %v, want no error and not stuck", err, stuck)
	}
	if !s.closed {
		t.Error("the drive did not end its stream of Consume")
	}

	unread := errors.New("the count is not an INT64")
	s = newCompactServer(t, []string{"e0", "e1", "e2"}, nil)
	s.waitErr = unread
	if _, _, err := driveCompact(Context(t), s, 0, 0, &recorder{}); !errors.Is(err, unread) {
		t.Errorf("the drive ended with the error %v, want %v", err, unread)
	}
}
