package bind

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func TestBindRejectsDropOutboxAndBindDropOutboxRejectsOtherStatements(t *testing.T) {
	dropParsed, perr := syntax.Parse("DROP OUTBOX TO GLOBAL")
	if perr != nil {
		t.Fatalf("parse DROP OUTBOX: %v", perr)
	}
	if _, err := Bind(dropParsed, Catalog{}, Request{}); err == nil {
		t.Fatal("Bind accepted DROP OUTBOX, want INVALID_REQUEST")
	} else if derr, ok := errors.AsType[*dberr.Error](err); !ok || derr.Reason() != reasons.InvalidRequest {
		t.Fatalf("Bind(DROP OUTBOX) error = %v, want INVALID_REQUEST", err)
	}

	got, params, err := BindDropOutbox(dropParsed, Catalog{})
	if err != nil {
		t.Fatalf("BindDropOutbox(DROP OUTBOX TO GLOBAL): %v", err)
	}
	if !got.To || got.Tenant != nil || got.TenantType != 0 || got.Target != nil || len(params) != 0 {
		t.Fatalf("unexpected DropOutbox: %+v params=%v", got, params)
	}

	selParsed, perr := syntax.Parse("SELECT 1")
	if perr != nil {
		t.Fatalf("parse SELECT: %v", perr)
	}
	if _, _, err := BindDropOutbox(selParsed, Catalog{}); err == nil {
		t.Fatal("BindDropOutbox accepted SELECT, want INVALID_REQUEST")
	} else if derr, ok := errors.AsType[*dberr.Error](err); !ok || derr.Reason() != reasons.InvalidRequest {
		t.Fatalf("BindDropOutbox(SELECT) error = %v, want INVALID_REQUEST", err)
	}
}
