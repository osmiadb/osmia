package model

import (
	"fmt"
	"io/fs"
	"math"
	"path"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// FixedUnit identifies the unit of a storage engine fixed value.
type FixedUnit int

const (
	// UnitBytes is bytes.
	UnitBytes FixedUnit = iota + 1
	// UnitKiB is kibibytes.
	UnitKiB
	// UnitMiB is mebibytes.
	UnitMiB
	// UnitGiB is gibibytes.
	UnitGiB
	// UnitCount is a dimensionless count.
	UnitCount
	// UnitBitsPerKey is Bloom filter bits per key.
	UnitBitsPerKey
	// UnitHours is hours.
	UnitHours
	// UnitMiBPerSecond is mebibytes per second.
	UnitMiBPerSecond
	// UnitSeconds is seconds.
	UnitSeconds
)

// AllFixedUnits returns all fixed value units.
func AllFixedUnits() []FixedUnit {
	return []FixedUnit{
		UnitBytes, UnitKiB, UnitMiB, UnitGiB,
		UnitCount, UnitBitsPerKey, UnitHours, UnitMiBPerSecond, UnitSeconds,
	}
}

// ProtoName returns the protobuf enum value name.
func (u FixedUnit) ProtoName() string {
	switch u {
	case UnitBytes:
		return "UNIT_BYTES"
	case UnitKiB:
		return "UNIT_KIB"
	case UnitMiB:
		return "UNIT_MIB"
	case UnitGiB:
		return "UNIT_GIB"
	case UnitCount:
		return "UNIT_COUNT"
	case UnitBitsPerKey:
		return "UNIT_BITS_PER_KEY"
	case UnitHours:
		return "UNIT_HOURS"
	case UnitMiBPerSecond:
		return "UNIT_MIB_PER_SECOND"
	case UnitSeconds:
		return "UNIT_SECONDS"
	}
	return ""
}

// Scale returns the number of base units in one unit.
func (u FixedUnit) Scale() int64 {
	switch u {
	case UnitBytes, UnitCount, UnitBitsPerKey:
		return 1
	case UnitKiB:
		return 1 << 10
	case UnitMiB, UnitMiBPerSecond:
		return 1 << 20
	case UnitGiB:
		return 1 << 30
	case UnitHours:
		return 3600e9
	case UnitSeconds:
		return 1e9
	}
	return 0
}

// IsByteUnit reports whether u measures a byte size eligible for a memory-limit share.
func (u FixedUnit) IsByteUnit() bool {
	switch u {
	case UnitBytes, UnitKiB, UnitMiB, UnitGiB:
		return true
	case UnitCount, UnitBitsPerKey, UnitHours, UnitMiBPerSecond, UnitSeconds:
		return false
	}
	return false
}

func parseFixedUnit(name string) (FixedUnit, bool) {
	for _, u := range AllFixedUnits() {
		if u.ProtoName() == name {
			return u, true
		}
	}
	return 0, false
}

var fixedNameRE = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)

// FixedValue is one validated fixed value of the storage engine.
type FixedValue struct {
	name        string
	ident       string
	description string
	amount      uint64
	unit        FixedUnit
	divisor     uint32
}

// Name returns the snake_case value name.
func (v FixedValue) Name() string { return v.name }

// Ident returns the generated Go constant identifier prefix.
func (v FixedValue) Ident() string { return v.ident }

// Description returns the value description.
func (v FixedValue) Description() string { return v.description }

// Amount returns the raw numeric amount in Unit.
func (v FixedValue) Amount() uint64 { return v.amount }

// Unit returns the value's unit.
func (v FixedValue) Unit() FixedUnit { return v.unit }

// Divisor returns the memory-limit divisor, or 0 when fixed.
func (v FixedValue) Divisor() uint32 { return v.divisor }

// FixedValueList is the validated list of storage engine fixed values.
type FixedValueList struct {
	path   string
	pkg    string
	values []FixedValue
}

// Path returns the slash-separated path of defs/storagefixed.txtpb.
func (l *FixedValueList) Path() string { return l.path }

// Package returns the generated Go package name.
func (l *FixedValueList) Package() string { return l.pkg }

// Values returns a copy of the validated fixed values.
func (l *FixedValueList) Values() []FixedValue { return slices.Clone(l.values) }

func readStorageFixed(root fs.FS, p string, files *protoregistry.Files) (*FixedValueList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	listFields, err := checkFields(md, fieldSpec{"repeated StorageFixedValue values", "values", protoreflect.MessageKind, true}, retiredSpec)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	vf, err := checkFields(listFields[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"uint64 amount", "amount", protoreflect.Uint64Kind, false},
		fieldSpec{"Unit unit", "unit", protoreflect.EnumKind, false},
		fieldSpec{"uint32 memory_limit_divisor", "memory_limit_divisor", protoreflect.Uint32Kind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	for _, u := range AllFixedUnits() {
		if vf[3].Enum().Values().ByName(protoreflect.Name(u.ProtoName())) == nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: the enum %s has no value %s", p, vf[3].Enum().FullName(), u.ProtoName())
		}
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	l := &FixedValueList{
		path: p,
		pkg:  strings.TrimSuffix(path.Base(p), ".txtpb"),
	}
	var names []string
	values := msg.Get(listFields[0]).List()
	for i := range values.Len() {
		m := values.Get(i).Message()
		rawUnit := enumName(vf[3], m)
		unit, ok := parseFixedUnit(rawUnit)
		v := FixedValue{
			name:        m.Get(vf[0]).String(),
			description: m.Get(vf[1]).String(),
			amount:      m.Get(vf[2]).Uint(),
			unit:        unit,
			divisor:     uint32(m.Get(vf[4]).Uint()),
		}
		if err := v.check(p, i, ok, rawUnit); err != nil {
			return nil, SourceDoc{}, err
		}
		v.ident = GoName(v.name)
		names = append(names, v.name)
		l.values = append(l.values, v)
	}
	idents := map[string]string{}
	for _, v := range l.values {
		if v.divisor != 0 {
			for _, id := range []string{v.ident + "WithoutMemoryLimit", v.ident + "MemoryLimitDivisor"} {
				idents[id] = fmt.Sprintf("the item %q", v.name)
			}
		}
	}
	if err := checkItemNames(p, names, idents); err != nil {
		return nil, SourceDoc{}, err
	}
	return l, makeSourceDoc(p, md, msg), nil
}

func (v FixedValue) check(p string, i int, hasUnit bool, rawUnit string) error {
	switch {
	case !fixedNameRE.MatchString(v.name):
		return fmt.Errorf("%s: item %d: the name %q must be lowercase words joined by \"_\"", p, i+1, v.name)
	case v.description == "":
		return fmt.Errorf("%s: item %d: the value %s has no description", p, i+1, v.name)
	case !hasUnit:
		return fmt.Errorf("%s: item %d: the value %s has no unit; set the field unit", p, i+1, v.name)
	case v.amount == 0:
		return fmt.Errorf("%s: item %d: the value %s has the amount 0; a fixed value is larger than 0", p, i+1, v.name)
	case v.amount > uint64(math.MaxInt64/v.unit.Scale()):
		return fmt.Errorf("%s: item %d: the value %s is %d of %s, which is more than a Go int64 holds", p, i+1, v.name, v.amount, rawUnit)
	case v.divisor == 1:
		return fmt.Errorf("%s: item %d: the value %s divides the memory limit by 1; a share of the memory limit divides it by 2 or more", p, i+1, v.name)
	case v.divisor != 0 && !v.unit.IsByteUnit():
		return fmt.Errorf("%s: item %d: the value %s is a share of the memory limit, but its unit %s is not a unit of bytes", p, i+1, v.name, rawUnit)
	}
	return checkText(p, i, "description", v.description)
}
