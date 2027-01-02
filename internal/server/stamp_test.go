package server

import (
	"bytes"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"google.golang.org/protobuf/proto"
)

type recordingQueryStream struct {
	sent []*osmiav1.QueryResponse
}

func (s *recordingQueryStream) Send(msg *osmiav1.QueryResponse) error {
	s.sent = append(s.sent, msg)
	return nil
}

func TestQueryPartsSetsStampOnlyOnFinalFrame(t *testing.T) {
	cols := []queryprocessor.Column{{Name: "v", Type: types.Of(types.String)}}
	big := types.StringValue(strings.Repeat("a", queryPartBytes))
	tok := "s1." + strings.Repeat("b", stamp.EncodedLen-3)

	t.Run("zero_rows", func(t *testing.T) {
		stream := &recordingQueryStream{}
		p := &queryParts{stream: stream}
		if err := p.Columns(cols); err != nil {
			t.Fatal(err)
		}
		p.setStamp(tok)
		if err := p.flush(); err != nil {
			t.Fatal(err)
		}
		if len(stream.sent) != 1 || stream.sent[0].GetStamp() != tok {
			t.Fatalf("zero-row sent = %d frames, stamp=%q; want 1 frame with %q", len(stream.sent), stream.sent[0].GetStamp(), tok)
		}
	})

	t.Run("multi_frame_exact_flush_boundary", func(t *testing.T) {
		stream := &recordingQueryStream{}
		p := &queryParts{stream: stream}
		if err := p.Columns(cols); err != nil {
			t.Fatal(err)
		}
		if err := p.Row([]types.Value{big}); err != nil {
			t.Fatal(err)
		}
		if err := p.Row([]types.Value{big}); err != nil {
			t.Fatal(err)
		}
		p.setStamp(tok)
		if err := p.flush(); err != nil {
			t.Fatal(err)
		}
		if len(stream.sent) != 3 {
			t.Fatalf("sent frames = %d, want 3 (2 row frames + 1 final stamp frame)", len(stream.sent))
		}
		for i, frame := range stream.sent[:len(stream.sent)-1] {
			if frame.GetStamp() != "" {
				t.Fatalf("intermediate frame %d carried stamp %q", i, frame.GetStamp())
			}
		}
		last := stream.sent[len(stream.sent)-1]
		if last.GetStamp() != tok || len(last.GetRows()) != 0 {
			t.Fatalf("final frame = (rows=%d, stamp=%q), want (0, %q)", len(last.GetRows()), last.GetStamp(), tok)
		}
	})
}

func TestExecuteTxCandidateStampFitsAndIsReplaced(t *testing.T) {
	placeholder := strings.Repeat("0", stamp.EncodedLen)

	// Verify fitResponse rejects responses that fit without the 163-byte
	// candidate Stamp but exceed responseMaxBytes once Stamp is included.
	without := &osmiav1.ExecuteTxResponse{}
	baseSize := proto.Size(without)
	pad := responseMaxBytes - baseSize - 50
	without.Watermark = string(bytes.Repeat([]byte("w"), pad-10))
	if err := fitResponse(without); err != nil {
		t.Fatalf("fitResponse without stamp rejected %d bytes: %v", proto.Size(without), err)
	}
	with := &osmiav1.ExecuteTxResponse{Watermark: without.Watermark, Stamp: placeholder}
	err := fitResponse(with)
	wantServerReason(t, err, reasons.SizeLimitExceeded, "")

	// Verify ExecuteTx replaces the 163-byte candidate placeholder with meta.Stamp.
	svc, _ := setupPreCommitService(t, 0)
	res, err := svc.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{{Sql: "SELECT 1"}},
	})
	if err != nil {
		t.Fatalf("ExecuteTx: %v", err)
	}
	if got := res.GetStamp(); len(got) != stamp.EncodedLen || got == placeholder {
		t.Fatalf("ExecuteTx stamp = %q (len=%d), want signed stamp != placeholder", got, len(got))
	}
	if _, err := stamp.Parse(res.GetStamp()); err != nil {
		t.Fatalf("stamp.Parse(%q): %v", res.GetStamp(), err)
	}
}
