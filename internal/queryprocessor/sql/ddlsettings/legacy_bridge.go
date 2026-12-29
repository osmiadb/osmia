package ddlsettings

import (
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// legacyAliases maps parenthesized WITH (...)/SET (...) setting aliases to
// their unified setting names.
var legacyAliases = map[string]string{
	"max_size":                        "max_bytes",
	"max_size_per_tenant":             "max_bytes_per_tenant",
	"max_inflight":                    "max_delivering",
	"max_inflight_per_tenant":         "max_delivering_per_tenant",
	"dead_letter_max_size":            "dead_letter_max_bytes",
	"dead_letter_max_size_per_tenant": "dead_letter_max_bytes_per_tenant",
	"completed_max_size":              "completed_max_bytes",
}

// legacySizeAliases lists the legacy byte-limit aliases that accept quoted
// space-separated size strings in parenthesized WITH (...)/SET (...) clauses.
var legacySizeAliases = map[string]bool{
	"max_size":                        true,
	"max_size_per_tenant":             true,
	"dead_letter_max_size":            true,
	"dead_letter_max_size_per_tenant": true,
	"completed_max_size":              true,
}

func legacyLookup(s *Schema, name *syntax.Ident) (st *Setting, usedLegacySizeAlias bool) {
	if found := s.lookup(name); found != nil {
		return found, false
	}
	for alias, canonical := range legacyAliases {
		if name.Name == alias || !name.Quoted && asciiEqualFold(name.Name, alias) {
			if found := s.lookupExactName(canonical); found != nil {
				return found, legacySizeAliases[alias]
			}
		}
	}
	return nil, false
}

func legacySettingValue(st *Setting, e syntax.Expr, usedLegacySizeAlias bool) (val Value, handled bool, err error) {
	if _, isTyped := e.(*syntax.TypedLiteral); isTyped {
		return Value{}, true, st.mismatch(e, syntax.SettingsClauseLegacyParen, usedLegacySizeAlias)
	}
	lit, negative, ok := literal(e)
	if !ok || lit.Kind != syntax.LiteralString {
		return Value{}, false, nil
	}
	if negative {
		return Value{}, true, st.mismatch(e, syntax.SettingsClauseLegacyParen, usedLegacySizeAlias)
	}
	raw := lit.Text.Raw()
	switch st.Kind {
	case Interval:
		iv, err := timeval.ParseInterval(raw)
		if err != nil {
			return Value{}, true, st.within(err)
		}
		v, err := st.checkIntervalBounds(iv)
		return v, true, err
	case ByteSize:
		if !usedLegacySizeAlias {
			return Value{}, true, st.mismatch(e, syntax.SettingsClauseLegacyParen, usedLegacySizeAlias)
		}
		n, err := parseLegacySize(raw)
		if err != nil {
			return Value{}, true, st.within(err)
		}
		v, err := st.checkSizeBounds(n)
		return v, true, err
	case Uint64Count, Timestamp, Enum, Text, StringArray, TableTTL:
		return Value{}, false, nil
	}
	return Value{}, false, nil
}

func legacyForm(st *Setting, usedLegacySizeAlias bool) (dberr.Msg, bool) {
	switch st.Kind {
	case Interval:
		return dberr.Sprintf("a string literal of an interval such as '30 seconds'"), true
	case ByteSize:
		if usedLegacySizeAlias {
			return dberr.Sprintf("a string literal of a size such as '100 MiB'"), true
		}
		return dberr.Msg{}, false
	case Timestamp:
		if len(st.Choices) > 0 {
			return dberr.Sprintf("a string literal of one of %s, or of a time such as '2026-01-15T09:00:00+09:00'", st.choices()), true
		}
		return dberr.Sprintf("a string literal of a time such as '2026-01-15T09:00:00+09:00'"), true
	case Uint64Count, Enum, Text, StringArray, TableTTL:
		return dberr.Msg{}, false
	}
	return dberr.Msg{}, false
}

const legacySizeForm = "write a number and a unit with one space between them, such as '1.5 GiB'; the unit is B, KiB, MiB, GiB, or TiB"

// parseLegacySize parses a space-separated quoted size such as "1.5 GiB".
func parseLegacySize(text string) (uint64, error) {
	num, unit, ok := strings.Cut(text, " ")
	shift, known := sizeUnits[unit]
	if !ok || !known {
		return 0, dberr.New(reasons.InvalidValue, "the size has no unit that follows the number after one space; "+legacySizeForm)
	}
	whole, frac, _ := strings.Cut(num, ".")
	if whole == "" || !digits(whole) || !digits(frac) || strings.Contains(num, ".") && frac == "" {
		return 0, dberr.New(reasons.InvalidValue, "the number of the size is not decimal digits with an optional fraction; "+legacySizeForm)
	}
	return computeSizeBytes(whole, frac, shift)
}

func digits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
