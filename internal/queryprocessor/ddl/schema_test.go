package ddl

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// namespaceWith returns a transaction with the namespace billing at the ID 2
// and the table invoices in it at the ID 3.
func namespaceWith(t *testing.T) *memTxn {
	t.Helper()
	m := &memTxn{keys: map[string][]byte{}}
	if err := CreateNamespace(m, "billing", &catalog.Namespace{ID: 2}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if err := CreateTable(m, 2, "invoices", "billing.invoices", oneColumnTable(t, 3)); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	return m
}

// DropNamespace of a namespace with a table fails with DEPENDENTS_EXIST,
// and removes nothing. With
// cascade, it removes the table and the namespace, and leaves no key of
// either.
func TestDropNamespaceDropsItsTablesOnlyWithCascade(t *testing.T) {
	m := namespaceWith(t)
	_, err := DropNamespace(m, statementAccount(t), 2, "billing", false)
	wantReason(t, "DropNamespace without cascade", err, reasons.DependentsExist)
	if len(m.keys) != 4 {
		t.Errorf("the failed DropNamespace left %d keys, want the 4 keys of the namespace and the table", len(m.keys))
	}
	if _, err := DropNamespace(m, statementAccount(t), 2, "billing", true); err != nil {
		t.Fatalf("DropNamespace with cascade: %v", err)
	}
	if len(m.keys) != 0 {
		t.Errorf("DropNamespace with cascade left the keys %q, want none", m.keys)
	}
}

// DropNamespace fails without a reason when a name in the namespace names an
// object that is not a table, or a table without a definition: the catalog
// has a defect.
func TestDropNamespaceReportsADefectOfTheCatalog(t *testing.T) {
	for _, c := range []struct {
		name    string
		corrupt func(m *memTxn)
	}{
		{"a name of a namespace", func(m *memTxn) {
			target, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: 4})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Put(catalog.NameKey(2, "other"), target); err != nil {
				t.Fatal(err)
			}
		}},
		{"a table without a definition", func(m *memTxn) {
			if err := m.Delete(catalog.DescriptorKey(3)); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		m := namespaceWith(t)
		c.corrupt(m)
		_, err := DropNamespace(m, statementAccount(t), 2, "billing", true)
		if _, ok := errors.AsType[*dberr.Error](err); err == nil || ok {
			t.Errorf("%s: DropNamespace = %v, want an error without a reason", c.name, err)
		}
	}
}

// DropNamespace with cascade counts the names that it holds in the working
// memory of the statement, and fails with SIZE_LIMIT_EXCEEDED at its limit.
func TestDropNamespaceCountsTheNamesThatItHolds(t *testing.T) {
	m := namespaceWith(t)
	acct := statementAccount(t)
	if err := acct.Hold(account.MemoryMax); err != nil {
		t.Fatal(err)
	}
	_, dropErr := DropNamespace(m, acct, 2, "billing", true)
	wantReason(t, "DropNamespace in a full statement", dropErr, reasons.SizeLimitExceeded)
}
