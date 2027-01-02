package server

import (
	"context"

	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// queryPartBytes is the size of the rows after which Query sends a part of
// its result.
const queryPartBytes = 1 << 20

// Query runs the query of the request on the last committed state, with the
// tenant ID of the request, and sends its rows in parts, as it reads them. The first part has the columns.
// A result with no row has one part. The response has no limit of size.
//
// A send waits while the client does not read, by the flow control of the
// protocol, and the query reads no more meanwhile. When the query fails
// after some parts, the client has those parts, and then gets the error.
// The response has the catalog version of the snapshot of the query in its
// header.
func (s *databaseService) Query(ctx context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	tag, err := parseRequestTag(req.GetTag(), "QueryRequest")
	if err != nil {
		return err
	}
	fence, err := fenceDigest(req.GetFenceToken(), req.GetTenant(), "QueryRequest")
	if err != nil {
		return err
	}
	ps, err := params(req.GetParams(), dberr.Sprintf("the query"))
	if err != nil {
		return err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return err
	}
	ctx = queryprocessor.WithRequestTag(ctx, tag)
	ctx = queryprocessor.WithMinWatermark(ctx, req.GetMinWatermark())
	tn, lpOpt, err := s.resolveTenantWithScope(ctx, l, req.GetTenant(), "QueryRequest")
	if err != nil {
		return err
	}
	qc, err := s.queryCapFrom(lpOpt, tn)
	if err != nil {
		return err
	}
	out := &queryParts{stream: stream}
	ctx = queryprocessor.WithCatalogVersionReport(ctx, func(ver queryprocessor.LSN) { setCatalogVersionHeader(ctx, ver) })
	ctx = queryprocessor.WithWatermarkReport(ctx, out.setWatermark)
	ctx = queryprocessor.WithStampReport(ctx, out.setStamp)
	ctx = queryprocessor.WithYieldReport(ctx, out.setYield)
	tokens, err := l.FencedQueryPage(ctx, tn, fence, req.GetSql(), ps, req.GetPageSize(), req.GetPageToken(), out, qc)
	if err != nil {
		return s.recordIfAuthFailure(err)
	}
	out.setTokens(tokens)
	return out.flush()
}

type queryStream interface {
	Send(*osmiav1.QueryResponse) error
}

// queryParts is the queryprocessor.Rows of Query. It gathers the rows into
// parts, and sends each part on the stream when its rows reach
// queryPartBytes.
type queryParts struct {
	stream queryStream
	// part is the part that is not sent yet, and size is the size of its
	// rows. part is nil before the columns.
	part *osmiav1.QueryResponse
	size int
	// sent is true after the first send.
	sent bool
	// cols are the columns of the rows.
	cols []queryprocessor.Column
	// watermark is attached only to the final response frame after execution succeeds.
	watermark string
	// stamp is attached only to the final response frame after execution succeeds.
	stamp string
	// yield releases any held heavy-statement seat before blocking on stream.Send.
	yield func()
}

var _ queryprocessor.Rows = (*queryParts)(nil)

// Columns starts the first part with the columns.
func (p *queryParts) Columns(cols []queryprocessor.Column) error {
	p.part = &osmiav1.QueryResponse{Columns: resultColumns(cols)}
	p.cols = cols
	return nil
}

// Row adds the row to the part, and sends the part when its rows reach
// queryPartBytes.
func (p *queryParts) Row(values []types.Value) error {
	r := row(values, p.cols)
	p.part.Rows = append(p.part.Rows, r)
	if p.size += proto.Size(r); p.size < queryPartBytes {
		return nil
	}
	return p.send()
}

// setTokens attaches pagination tokens to the final response frame.
func (p *queryParts) setTokens(tokens queryprocessor.PageTokens) {
	if p.part == nil {
		return
	}
	p.part.NextPageToken = tokens.Next
	p.part.PrevPageToken = tokens.Prev
}

func (p *queryParts) setWatermark(wm string) {
	p.watermark = wm
}

func (p *queryParts) setStamp(st string) {
	p.stamp = st
}

func (p *queryParts) setYield(fn func()) {
	p.yield = fn
}

// flush sends the part that has rows, the first part when nothing was sent,
// or a final frame carrying pagination tokens, the response watermark, or the
// response stamp.
func (p *queryParts) flush() error {
	if p.part != nil && p.watermark != "" {
		p.part.Watermark = p.watermark
	}
	if p.part != nil && p.stamp != "" {
		p.part.Stamp = p.stamp
	}
	if p.part != nil && (len(p.part.Rows) > 0 || !p.sent || p.part.NextPageToken != "" || p.part.PrevPageToken != "" || p.part.Watermark != "" || p.part.Stamp != "") {
		return p.send()
	}
	return nil
}

// send sends the part, and starts the next one.
func (p *queryParts) send() error {
	if p.yield != nil {
		p.yield()
	}
	if err := p.stream.Send(p.part); err != nil {
		return err
	}
	p.part, p.size, p.sent = &osmiav1.QueryResponse{}, 0, true
	return nil
}
