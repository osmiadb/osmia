package server

import (
	"context"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

// Watch is not implemented.
func (*databaseService) Watch(context.Context, *osmiav1.WatchRequest, osmiav1connect.DatabaseServiceWatchServerStream) error {
	return dberr.New(reasons.Unimplemented, "this server does not build Watch")
}
