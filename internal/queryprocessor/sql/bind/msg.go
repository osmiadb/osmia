package bind

import (
	"fmt"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

var publicNameIdent = sync.OnceValue(func() dberr.Ident {
	vn, err := types.ParseName("schema", catalog.PublicName)
	if err != nil {
		panic(fmt.Sprintf("bind: invalid public namespace name: %v", err))
	}
	return dberr.IdentOf(vn)
})

func schemaIdent(s *syntax.Ident) dberr.Ident {
	if s != nil {
		return dberr.IdentOf(s)
	}
	return publicNameIdent()
}

func nameIdent(objectType, name string) dberr.Ident {
	vn, err := types.ParseName(objectType, name)
	if err != nil {
		panic(fmt.Sprintf("bind: invalid %s name: %v", objectType, err))
	}
	return dberr.IdentOf(vn)
}

func qualifiedIdent(full string) dberr.Ident {
	ns, obj, ok := strings.Cut(full, ".")
	if !ok {
		return nameIdent("object", full)
	}
	return dberr.Qualified(nameIdent("schema", ns), nameIdent("object", obj))
}

func objectKindWord(k catalog.ObjectKind) dberr.Msg {
	switch k {
	case catalog.KindNamespace:
		return dberr.Sprintf("namespace")
	case catalog.KindTable:
		return dberr.Sprintf("table")
	case catalog.KindStream:
		return dberr.Sprintf("stream")
	case catalog.KindConsumer:
		return dberr.Sprintf("consumer")
	case catalog.KindType:
		return dberr.Sprintf("type")
	case catalog.KindQueue:
		return dberr.Sprintf("queue")
	case catalog.KindSchedule:
		return dberr.Sprintf("schedule")
	default:
		panic(fmt.Sprintf("bind: unknown catalog.ObjectKind %d", k))
	}
}

func objectKindUpper(k catalog.ObjectKind) dberr.Msg {
	switch k {
	case catalog.KindNamespace:
		return dberr.Sprintf("NAMESPACE")
	case catalog.KindTable:
		return dberr.Sprintf("TABLE")
	case catalog.KindStream:
		return dberr.Sprintf("STREAM")
	case catalog.KindConsumer:
		return dberr.Sprintf("CONSUMER")
	case catalog.KindType:
		return dberr.Sprintf("TYPE")
	case catalog.KindQueue:
		return dberr.Sprintf("QUEUE")
	case catalog.KindSchedule:
		return dberr.Sprintf("SCHEDULE")
	default:
		panic(fmt.Sprintf("bind: unknown catalog.ObjectKind %d", k))
	}
}

func objectTypeField(objectType string) dberr.FieldValue {
	switch objectType {
	case catalog.ObjectSchema:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema)
	case catalog.ObjectTable:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable)
	case catalog.ObjectColumn:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn)
	case catalog.ObjectIndex:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectIndex)
	case catalog.ObjectConstraint:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectConstraint)
	case catalog.ObjectLink:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink)
	case catalog.ObjectStream:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectStream)
	case catalog.ObjectConsumer:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectConsumer)
	case catalog.ObjectNominalType:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType)
	case catalog.ObjectQueue:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectQueue)
	case catalog.ObjectSchedule:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchedule)
	default:
		panic(fmt.Sprintf("bind: unknown object type %q", objectType))
	}
}

func kindWordsMsg(objectType string) dberr.Msg {
	switch objectType {
	case catalog.ObjectSchema:
		return dberr.Sprintf("schema")
	case catalog.ObjectTable:
		return dberr.Sprintf("table")
	case catalog.ObjectColumn:
		return dberr.Sprintf("column")
	case catalog.ObjectIndex:
		return dberr.Sprintf("index")
	case catalog.ObjectConstraint:
		return dberr.Sprintf("constraint")
	case catalog.ObjectLink:
		return dberr.Sprintf("link")
	case catalog.ObjectStream:
		return dberr.Sprintf("stream")
	case catalog.ObjectConsumer:
		return dberr.Sprintf("consumer")
	case catalog.ObjectNominalType:
		return dberr.Sprintf("type")
	case catalog.ObjectQueue:
		return dberr.Sprintf("queue")
	case catalog.ObjectSchedule:
		return dberr.Sprintf("schedule")
	default:
		panic(fmt.Sprintf("bind: unknown object type %q", objectType))
	}
}

func alterActionMsg(a syntax.AlterAction) dberr.Msg {
	switch a {
	case syntax.AlterAddColumn:
		return dberr.Sprintf("ADD COLUMN")
	case syntax.AlterDropColumn:
		return dberr.Sprintf("DROP COLUMN")
	case syntax.AlterRenameTable:
		return dberr.Sprintf("RENAME TO")
	case syntax.AlterRenameColumn:
		return dberr.Sprintf("RENAME COLUMN")
	case syntax.AlterSetDefault:
		return dberr.Sprintf("ALTER COLUMN ... SET DEFAULT")
	case syntax.AlterDropDefault:
		return dberr.Sprintf("ALTER COLUMN ... DROP DEFAULT")
	case syntax.AlterSetDataType:
		return dberr.Sprintf("ALTER COLUMN ... SET DATA TYPE")
	case syntax.AlterDropExpression:
		return dberr.Sprintf("ALTER COLUMN ... DROP EXPRESSION")
	case syntax.AlterAddField:
		return dberr.Sprintf("ALTER COLUMN ... ADD FIELD")
	case syntax.AlterRenameField:
		return dberr.Sprintf("ALTER COLUMN ... RENAME FIELD")
	case syntax.AlterDropField:
		return dberr.Sprintf("ALTER COLUMN ... DROP FIELD")
	case syntax.AlterSetColumnTTL:
		return dberr.Sprintf("ALTER COLUMN ... SET TTL")
	case syntax.AlterDropColumnTTL:
		return dberr.Sprintf("ALTER COLUMN ... DROP TTL")
	case syntax.AlterAddIndex:
		return dberr.Sprintf("ADD INDEX")
	case syntax.AlterDropIndex:
		return dberr.Sprintf("DROP INDEX")
	case syntax.AlterRebuildIndex:
		return dberr.Sprintf("REBUILD INDEX")
	case syntax.AlterAddConstraint:
		return dberr.Sprintf("ADD CONSTRAINT")
	case syntax.AlterDropConstraint:
		return dberr.Sprintf("DROP CONSTRAINT")
	case syntax.AlterRebuildConstraint:
		return dberr.Sprintf("REBUILD CONSTRAINT")
	case syntax.AlterSetTTL:
		return dberr.Sprintf("SET TTL")
	case syntax.AlterDropTTL:
		return dberr.Sprintf("DROP TTL")
	case syntax.AlterAddLink:
		return dberr.Sprintf("ADD LINK")
	case syntax.AlterDropLink:
		return dberr.Sprintf("DROP LINK")
	default:
		panic(fmt.Sprintf("bind: unknown syntax.AlterAction %d", a))
	}
}

func arithOpMsg(op syntax.BinaryOp) dberr.Msg {
	switch op {
	case syntax.OpAdd:
		return dberr.Sprintf("+")
	case syntax.OpSub:
		return dberr.Sprintf("-")
	case syntax.OpMul:
		return dberr.Sprintf("*")
	case syntax.OpDiv:
		return dberr.Sprintf("/")
	case syntax.OpMod:
		return dberr.Sprintf("%%")
	case syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
		syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText,
		syntax.OpIndex, syntax.OpField, syntax.OpProject:
		panic(fmt.Sprintf("bind: non-arithmetic syntax.BinaryOp %d", op))
	default:
		panic(fmt.Sprintf("bind: unknown syntax.BinaryOp %d", op))
	}
}

func statementClassTitle(title string) dberr.Msg {
	switch title {
	case "Query":
		return dberr.Sprintf("Query")
	case "Table DML":
		return dberr.Sprintf("Table DML")
	case "Stream and consumer operations (DML)":
		return dberr.Sprintf("Stream and consumer operations (DML)")
	case "Tenant operations":
		return dberr.Sprintf("Tenant operations")
	case "DDL":
		return dberr.Sprintf("DDL")
	case "Authentication and privileges":
		return dberr.Sprintf("Authentication and privileges")
	case "Job registration":
		return dberr.Sprintf("Job registration")
	case "Job control":
		return dberr.Sprintf("Job control")
	case "Operational control":
		return dberr.Sprintf("Operational control")
	case "Transaction control":
		return dberr.Sprintf("Transaction control")
	case "Lease extension":
		return dberr.Sprintf("Lease extension")
	default:
		panic(fmt.Sprintf("bind: unknown statement class title %q", title))
	}
}

func joinIdents(parts []*syntax.Ident) dberr.Ident {
	out := dberr.IdentOf(parts[0])
	for _, p := range parts[1:] {
		out = dberr.Qualified(out, dberr.IdentOf(p))
	}
	return out
}
