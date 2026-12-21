package server

import (
	"context"
	"strconv"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

const (
	catalogVersionHeader    = "x-osmia-catalog-version"
	minCatalogVersionHeader = "x-osmia-min-catalog-version"
)

// parseMinCatalogVersion reads x-osmia-min-catalog-version from the inbound
// gRPC metadata or HTTP headers as a non-negative base-10 uint64.
func parseMinCatalogVersion(ctx context.Context) (uint64, bool, error) {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return 0, false, nil
	}
	return parseMinCatalogVersionHeader(info.RequestHeader())
}

func parseMinCatalogVersionHeader(h *connect.Header) (uint64, bool, error) {
	vals := h.Values(minCatalogVersionHeader)
	if len(vals) == 0 {
		return 0, false, nil
	}
	if len(vals) > 1 {
		return 0, false, dberr.New(reasons.InvalidValue, "the header x-osmia-min-catalog-version has more than one value; send at most one")
	}
	raw := vals[0]
	if raw == "" {
		return 0, false, invalidMinCatalogVersion()
	}
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false, invalidMinCatalogVersion()
		}
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, false, invalidMinCatalogVersion()
	}
	return v, true, nil
}

func invalidMinCatalogVersion() error {
	return dberr.New(reasons.InvalidValue, "the header x-osmia-min-catalog-version is not a base-10 unsigned 64-bit integer")
}

func withMinCatalogVersion(ctx context.Context) (context.Context, error) {
	ver, set, err := parseMinCatalogVersion(ctx)
	if err != nil || !set {
		return ctx, err
	}
	return queryprocessor.WithMinCatalogVersion(ctx, ver), nil
}

func setCatalogVersionHeader(ctx context.Context, ver queryprocessor.LSN) {
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		info.ResponseHeader().Set(catalogVersionHeader, strconv.FormatUint(uint64(ver), 10))
	}
}
