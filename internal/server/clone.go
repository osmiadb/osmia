package server

import (
	"context"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

// Clone returns UNIMPLEMENTED because online cloning is not implemented.
func (s *databaseService) Clone(context.Context, *osmiav1.CloneRequest, osmiav1connect.DatabaseServiceCloneServerStream) error {
	return dberr.New(reasons.Unimplemented, "Clone is not implemented")
}
