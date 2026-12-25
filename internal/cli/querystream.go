package cli

import (
	"context"
	"errors"
	"fmt"
	"io"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

// readQueryStream runs req, and calls frame with each response of the stream
// in order. It always closes the stream. An error of frame comes back as it
// is, and an error of the RPC comes back through wrapRPC.
func readQueryStream(
	ctx context.Context,
	db osmiav1connect.DatabaseServiceClient,
	req *osmiav1.QueryRequest,
	wrapRPC func(error) error,
	frame func(*osmiav1.QueryResponse) error,
) error {
	stream, err := db.Query(ctx, req)
	if err != nil {
		return wrapRPC(rpcError("", err))
	}
	for {
		resp, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return wrapRPC(errors.Join(rpcError("", rerr), stream.Close()))
		}
		if err := frame(resp); err != nil {
			return errors.Join(err, stream.Close())
		}
	}
	if err := stream.Close(); err != nil {
		return wrapRPC(rpcError("", err))
	}
	return nil
}

// readQueryRows runs req, and calls row with the values of each row. It does
// not read the column definitions: it is for a caller that reads the values
// by the positions of the select list that it wrote. what names the query in
// an error of the RPC.
func readQueryRows(
	ctx context.Context,
	db osmiav1connect.DatabaseServiceClient,
	req *osmiav1.QueryRequest,
	what string,
	row func([]*osmiav1.Value) error,
) error {
	wrap := func(err error) error { return fmt.Errorf("%s: %w", what, err) }
	return readQueryStream(ctx, db, req, wrap, func(resp *osmiav1.QueryResponse) error {
		for _, rw := range resp.GetRows() {
			if err := row(rw.GetValues()); err != nil {
				return err
			}
		}
		return nil
	})
}

// readQueryTable runs req, calls columns once with the column definitions,
// and then row with the values of each row. A result with no column
// definitions is an error, also when it has no row: a caller never takes it
// for an empty result. source names what the query reads in that error.
func readQueryTable(
	ctx context.Context,
	db osmiav1connect.DatabaseServiceClient,
	req *osmiav1.QueryRequest,
	source string,
	columns func([]*osmiav1.Column) error,
	row func([]*osmiav1.Value) error,
) error {
	started := false
	unwrapped := func(err error) error { return err }
	err := readQueryStream(ctx, db, req, unwrapped, func(resp *osmiav1.QueryResponse) error {
		if !started && len(resp.GetColumns()) > 0 {
			started = true
			if err := columns(resp.GetColumns()); err != nil {
				return err
			}
		}
		for _, rw := range resp.GetRows() {
			if !started {
				return fmt.Errorf("the server returned a row of %s without column definitions", source)
			}
			if err := row(rw.GetValues()); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !started {
		return fmt.Errorf("the server ended the result of %s without column definitions", source)
	}
	return nil
}
