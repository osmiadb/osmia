package cli

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/osmiadb/osmia/internal/fencetoken"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

const authKeygenName = "osmia auth keygen"

// runAuthKeygen runs osmia auth keygen. It makes a static token and the
// SHA-256 digest of it, or a fence token with --fence, from the random
// bytes of random, and writes them to the standard output. It touches no
// server, no data directory, and no file, and of the environment it reads
// only OSMIA_FORMAT.
func runAuthKeygen(args []string, sys IO, random io.Reader) clidefs.ExitCode {
	var fence, format string
	var hasFence, hasFormat bool
	own := []commandFlag{
		{name: "--fence", value: &fence, set: &hasFence, boolean: true},
		{name: "--format", value: &format, set: &hasFormat},
	}
	_, _, err := parseCommandOptions(clidefs.CommandAuthKeygen, args, own, nil, sys.LookupEnv)
	if errors.Is(err, errHelp) {
		if werr := writeAuthKeygenHelp(sys.Stdout); werr != nil {
			return fail(sys, authKeygenName, werr)
		}
		return clidefs.ExitCode0
	}
	if err == nil {
		format, err = keygenFormat(format, hasFormat, sys)
	}
	if err != nil {
		return fail(sys, authKeygenName, err)
	}
	var cols []string
	var values []string
	if hasFence && fence == "true" {
		token, gerr := fencetoken.GenerateFenceToken(random)
		if gerr != nil {
			return fail(sys, authKeygenName, gerr)
		}
		cols, values = []string{"fence_token"}, []string{token}
	} else {
		token, sum, gerr := fencetoken.GenerateStaticToken(random)
		if gerr != nil {
			return fail(sys, authKeygenName, gerr)
		}
		cols, values = []string{"token", "sha256"}, []string{token, sum}
	}
	if werr := writeKeys(sys.Stdout, format, cols, values); werr != nil {
		return fail(sys, authKeygenName, werr)
	}
	return clidefs.ExitCode0
}

// keygenFormat returns the output format of osmia auth keygen: the value
// of --format, or of OSMIA_FORMAT, or table on a terminal and json
// otherwise.
func keygenFormat(flag string, hasFlag bool, sys IO) (string, error) {
	o := clidefs.OptionFormat
	v, source := flag, "the flag "+o.Name()
	if !hasFlag {
		var ok bool
		if v, ok = sys.LookupEnv(o.Env()); !ok {
			if sys.StdoutTerminal {
				return formatTable, nil
			}
			return formatJSON, nil
		}
		source = "the environment variable " + o.Env()
	}
	if err := checkValue(o, v); err != nil {
		return "", usagef("%s: %v", source, err)
	}
	return v, nil
}

// writeKeys writes the values of the columns cols in the format: one JSON
// object on one line, or a table of one row. The values are tokens and
// digests, whose characters need no escape in JSON.
func writeKeys(w io.Writer, format string, cols, values []string) error {
	if format == formatJSON {
		var b strings.Builder
		b.WriteByte('{')
		for i, c := range cols {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%q:%q", c, values[i])
		}
		b.WriteString("}\n")
		_, err := io.WriteString(w, b.String())
		return err
	}
	t := newTableWriter(w, systemviews.IsByteSizeSetting)
	columns := make([]*osmiav1.Column, len(cols))
	row := make([]*osmiav1.Value, len(cols))
	for i, c := range cols {
		columns[i] = &osmiav1.Column{Name: c, Type: "STRING"}
		row[i] = &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: values[i]}}
	}
	if err := t.columns(columns); err != nil {
		return err
	}
	if err := t.row(row); err != nil {
		return err
	}
	return t.end()
}

func writeAuthKeygenHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s [flags]\n\n%s.\nIt touches no server and no file.\n\nFlags:\n", authKeygenName, clidefs.CommandAuthKeygen.Description())
	b.WriteString("  --fence               Generate a fence token for FENCE TENANT, instead of a static token\n")
	fmt.Fprintf(&b, "  --format <format>     %s (env: %s, default: %s)\n", clidefs.OptionFormat.Description(), clidefs.OptionFormat.Env(), clidefs.OptionFormat.DefaultText())
	b.WriteString("  --help, -h            Show this help message\n")
	_, err := io.WriteString(w, b.String())
	return err
}
