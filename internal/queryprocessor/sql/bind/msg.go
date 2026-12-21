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
		panic(fmt.Sprintf("bind: invalid public namespace name: %v", err)) // unreachable: catalog.PublicName is a valid constant name
	}
	return dberr.IdentOf(vn)
})

func schemaIdent(s *syntax.Ident) dberr.Ident {
	if s != nil {
		return dberr.IdentOf(s)
	}
	return publicNameIdent()
}

func nameIdent(objectType dberr.ConstMsg, name string) dberr.Ident {
	vn, err := types.ParseName(objectType, name)
	if err != nil {
		panic(fmt.Sprintf("bind: invalid %s name: %v", objectType, err)) // unreachable: callers pass only catalog-validated or constant names
	}
	return dberr.IdentOf(vn)
}

func qualifiedIdent(full string) dberr.Ident {
	var out dberr.Ident
	first := true
	for seg := range strings.SplitSeq(full, ".") {
		if first {
			out = nameIdent("schema", seg)
			first = false
			continue
		}
		out = dberr.Qualified(out, nameIdent("object", seg))
	}
	return out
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
	}
	panic(fmt.Sprintf("bind: unknown catalog.ObjectKind %d", k)) // unreachable: exhaustive switch covers all catalog.ObjectKind values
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
	}
	panic(fmt.Sprintf("bind: unknown catalog.ObjectKind %d", k)) // unreachable: exhaustive switch covers all catalog.ObjectKind values
}

type bindObjectType uint8

const (
	objSchema bindObjectType = iota + 1
	objTable
	objColumn
	objIndex
	objConstraint
	objLink
	objStream
	objConsumer
	objNominalType
	objQueue
	objSchedule
)

func bindObjectTypeOfKind(k catalog.ObjectKind) bindObjectType {
	switch k {
	case catalog.KindNamespace:
		return objSchema
	case catalog.KindTable:
		return objTable
	case catalog.KindStream:
		return objStream
	case catalog.KindConsumer:
		return objConsumer
	case catalog.KindType:
		return objNominalType
	case catalog.KindQueue:
		return objQueue
	case catalog.KindSchedule:
		return objSchedule
	}
	panic(fmt.Sprintf("bind: unknown catalog.ObjectKind %d", k)) // unreachable: exhaustive switch covers all catalog.ObjectKind values
}

func (t bindObjectType) field() dberr.FieldValue {
	switch t {
	case objSchema:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema)
	case objTable:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable)
	case objColumn:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn)
	case objIndex:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectIndex)
	case objConstraint:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectConstraint)
	case objLink:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink)
	case objStream:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectStream)
	case objConsumer:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectConsumer)
	case objNominalType:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType)
	case objQueue:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectQueue)
	case objSchedule:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchedule)
	}
	panic(fmt.Sprintf("bind: unknown bindObjectType %d", t)) // unreachable: exhaustive switch covers all bindObjectType values
}

func (t bindObjectType) word() dberr.Msg {
	switch t {
	case objSchema:
		return dberr.Sprintf("schema")
	case objTable:
		return dberr.Sprintf("table")
	case objColumn:
		return dberr.Sprintf("column")
	case objIndex:
		return dberr.Sprintf("index")
	case objConstraint:
		return dberr.Sprintf("constraint")
	case objLink:
		return dberr.Sprintf("link")
	case objStream:
		return dberr.Sprintf("stream")
	case objConsumer:
		return dberr.Sprintf("consumer")
	case objNominalType:
		return dberr.Sprintf("type")
	case objQueue:
		return dberr.Sprintf("queue")
	case objSchedule:
		return dberr.Sprintf("schedule")
	}
	panic(fmt.Sprintf("bind: unknown bindObjectType %d", t)) // unreachable: exhaustive switch covers all bindObjectType values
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
	}
	panic(fmt.Sprintf("bind: unknown syntax.AlterAction %d", a)) // unreachable: exhaustive switch covers all syntax.AlterAction values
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
		panic(fmt.Sprintf("bind: non-arithmetic syntax.BinaryOp %d", op)) // unreachable: callers pass only OpAdd, OpSub, OpMul, OpDiv, or OpMod
	}
	panic(fmt.Sprintf("bind: unknown syntax.BinaryOp %d", op)) // unreachable: exhaustive switch covers all syntax.BinaryOp values
}

func joinIdents(parts []*syntax.Ident) dberr.Ident {
	out := dberr.IdentOf(parts[0])
	for _, p := range parts[1:] {
		out = dberr.Qualified(out, dberr.IdentOf(p))
	}
	return out
}
