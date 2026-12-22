package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

const sqlName = "osmia sql"

// prompt returns the prompt of the interactive mode. It shows the tenant of
// the statements, whether a transaction is open or aborted, and whether the
// statement goes on, as in "osmia(public.ws:t1)*> ".
func (s *session) prompt(continued bool) string {
	name := "osmia"
	if tn := s.tenant(); tn != nil {
		name += "(" + tenantText(tn) + ")"
	}
	switch {
	case continued:
		return strings.Repeat(" ", len(name)) + "-> "
	case s.aborted():
		return name + "!> "
	case s.inTx():
		return name + "*> "
	}
	return name + "> "
}

// runSQL runs osmia sql. With -c or -f, or when the standard input is not a
// terminal, it runs the statements of the text, and stops at the first
// statement that fails. Otherwise it reads statements from the terminal.
func runSQL(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	var command, file, pageSizeRaw, pageToken string
	var hasCommand, hasFile, hasPageSize, hasPageToken bool
	var paramArgs []string
	own := []commandFlag{
		{name: "-c", value: &command, set: &hasCommand},
		{name: "-f", value: &file, set: &hasFile},
		{name: "--page-size", value: &pageSizeRaw, set: &hasPageSize},
		{name: "--page-token", value: &pageToken, set: &hasPageToken},
		{name: "-p", list: &paramArgs},
		{name: "--param", list: &paramArgs},
	}
	opts, _, err := parseRemote(clidefs.CommandSql, args, own, sys.LookupEnv, sys.StdoutTerminal)
	if errors.Is(err, errHelp) {
		if werr := writeSQLHelp(sys.Stdout); werr != nil {
			return fail(sys, sqlName, werr)
		}
		return clidefs.ExitCode0
	}
	if err == nil && hasCommand && hasFile {
		err = usagef("-c and -f cannot be given together")
	}
	var pageSize uint32
	if err == nil && hasPageSize {
		pageSize, err = parsePageSize(pageSizeRaw)
	}
	if err == nil && hasPageToken && !hasPageSize {
		err = usagef("--page-token requires --page-size")
	}
	interactive := !hasCommand && !hasFile && sys.StdinTerminal
	if err == nil && hasPageToken && interactive {
		err = usagef("--page-token cannot be used in interactive mode")
	}
	var ps params
	if err == nil {
		ps, err = parseParamFlags(paramArgs)
	}
	if err != nil {
		return fail(sys, sqlName, err)
	}

	if interactive {
		db, closeIdle, err := newDatabaseClient(opts, sys.ReadFile)
		if err != nil {
			return fail(sys, sqlName, err)
		}
		defer closeIdle()
		in := bufio.NewReader(sys.Stdin)
		s := &session{
			db:       db,
			opts:     opts,
			pageSize: pageSize,
			pager:    newPager(in, sys.Stderr),
			params:   ps,
			out:      newResultWriter(opts.format, sys.Stdout),
			errOut:   sys.Stderr,
		}
		return runInteractive(ctx, s, in, sys)
	}

	var text string
	switch {
	case hasCommand:
		text = command
	case hasFile:
		data, rerr := sys.ReadFile(file)
		if rerr != nil {
			return fail(sys, sqlName, fmt.Errorf("read the file of -f: %w", rerr))
		}
		text = string(data)
	default:
		data, rerr := readAll(sys.Stdin)
		if rerr != nil {
			return fail(sys, sqlName, fmt.Errorf("read the standard input: %w", rerr))
		}
		text = data
	}

	statements := splitStatements(text)
	if hasPageToken && len(statements) != 1 {
		return fail(sys, sqlName, usagef("--page-token requires exactly 1 statement, got %d", len(statements)))
	}
	if unused := unusedParams(ps, statements); len(unused) > 0 {
		return fail(sys, sqlName, usagef("no statement names these parameters of -p or --param: $%s; give only the parameters that the statements name", strings.Join(unused, ", $")))
	}

	token := opt.None[string]()
	if hasPageToken {
		token = opt.Some(pageToken)
	}
	db, closeIdle, err := newDatabaseClient(opts, sys.ReadFile)
	if err != nil {
		return fail(sys, sqlName, err)
	}
	defer closeIdle()
	s := &session{
		db:        db,
		opts:      opts,
		pageSize:  pageSize,
		pageToken: token,
		params:    ps,
		out:       newResultWriter(opts.format, sys.Stdout),
		errOut:    sys.Stderr,
	}
	return runStatements(ctx, s, statements, sys)
}

func parsePageSize(v string) (uint32, error) {
	n, err := strconv.ParseUint(v, 10, 32)
	if err != nil || n == 0 {
		return 0, usagef("the flag --page-size needs an integer from 1 to %d", math.MaxUint32)
	}
	return uint32(n), nil
}

func splitStatements(text string) []string {
	statements, rest := syntax.SplitScript(text)
	if !syntax.Blank(rest) {
		statements = append(statements, rest)
	}
	return statements
}

func writeSQLHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s [flags]\n\n%s\n\nFlags:\n", sqlName, clidefs.CommandSql.Description())
	b.WriteString("  -c <sql>              Run the given SQL statements and exit\n")
	b.WriteString("  -f <file>             Run SQL statements from the given file and exit\n")
	b.WriteString("  --page-size <n>       Paginate SELECT and EXPLAIN SELECT with at most n rows per page\n")
	b.WriteString("  --page-token <token>  Start a single non-interactive statement at the given page token (requires --page-size)\n")
	b.WriteString("  -p, --param <name>=<expr>\n")
	b.WriteString("                        Set the named parameter $<name> to the constant <expr>; repeatable\n")
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, clidefs.CommandSql)
	_, err := io.WriteString(w, b.String())
	return err
}

func readAll(r io.Reader) (string, error) {
	var b strings.Builder
	_, err := io.Copy(&b, r)
	return b.String(), err
}

// runStatements runs statements in order. At the first statement that fails,
// it rolls back the open transaction and fails. A transaction that is still
// open at the end of the statements is rolled back, and the run fails.
func runStatements(ctx context.Context, s *session, statements []string, sys IO) clidefs.ExitCode {
	for i, sql := range statements {
		if err := s.run(ctx, sql); err != nil {
			err = fmt.Errorf("statement %d: %w", i+1, err)
			if s.inTx() {
				err = errors.Join(err, rolledBack(s))
			}
			return fail(sys, sqlName, err)
		}
	}
	if s.inTx() {
		return fail(sys, sqlName, errors.Join(errors.New("the text ended in a transaction"), rolledBack(s)))
	}
	return clidefs.ExitCode0
}

// rolledBack rolls back the open transaction, and returns an error that says
// so, or that the rollback failed.
func rolledBack(s *session) error {
	if err := s.abandon(); err != nil {
		return fmt.Errorf("the rollback of the open transaction failed: %w", rpcError("", err))
	}
	return errors.New("the open transaction was rolled back")
}

// runInteractive reads statements from the terminal, and runs each one when
// its ';' arrives. A failed statement does not end the run: in a
// transaction, it leaves the transaction aborted. A line that begins with
// '\' between two statements is a command of osmia sql, as runCommand says.
// At the end of the input, it rolls back the open transaction.
func runInteractive(ctx context.Context, s *session, in *bufio.Reader, sys IO) clidefs.ExitCode {
	var pending string
	for {
		if _, err := fmt.Fprint(sys.Stderr, s.prompt(!syntax.Blank(pending))); err != nil {
			return endInteractive(s, sys, err)
		}
		line, rerr := in.ReadString('\n')
		var statements []string
		if syntax.Blank(pending) && isCommand(line) {
			pending = ""
			if err := report(s, sys, s.runCommand(line)); err != nil {
				return endInteractive(s, sys, err)
			}
		} else {
			pending += line
			statements, pending = syntax.SplitScript(pending)
		}
		for _, sql := range statements {
			if err := report(s, sys, s.run(ctx, sql)); err != nil {
				return endInteractive(s, sys, err)
			}
		}
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) {
				return endInteractive(s, sys, fmt.Errorf("read the standard input: %w", rerr))
			}
			return endInteractive(s, sys, nil)
		}
	}
}

// report writes err, the failure of a statement or a command of the
// interactive mode, to the standard error, and returns nil. It returns err
// when the failure ends the session, and the error of the write when it
// fails.
func report(s *session, sys IO, err error) error {
	if err == nil {
		return nil
	}
	e, ok := errors.AsType[*statementError](err)
	if !ok {
		return err
	}
	if e.aborted {
		if s.aborted() {
			err = errors.Join(err, errors.New("the transaction is aborted, and the session sends no statement until ROLLBACK or COMMIT"))
		} else {
			err = errors.Join(err, errors.New("the transaction was rolled back"))
		}
	}
	_, werr := fmt.Fprintf(sys.Stderr, "%s: %v\n", sqlName, err)
	return werr
}

func pagerPrompt(hasNext, hasPrev bool) string {
	switch {
	case hasNext && hasPrev:
		return "-- more [Enter/n: next, p: prev, q: quit] -- "
	case hasNext:
		return "-- more [Enter/n: next, q: quit] -- "
	default:
		return "-- end [p: prev, q: quit] -- "
	}
}

// newPager returns a pagerFunc that prompts on stderr and reads navigation
// commands from in, sharing the interactive reader so buffered input is kept.
func newPager(in *bufio.Reader, stderr io.Writer) pagerFunc {
	return func(hasNext, hasPrev bool) (pagerAction, error) {
		for {
			if _, err := fmt.Fprint(stderr, pagerPrompt(hasNext, hasPrev)); err != nil {
				return pagerQuit, err
			}
			line, rerr := in.ReadString('\n')
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				return pagerQuit, fmt.Errorf("read the standard input: %w", rerr)
			}
			if errors.Is(rerr, io.EOF) && line == "" {
				return pagerQuit, nil
			}
			switch strings.ToLower(strings.TrimSpace(line)) {
			case "", "n":
				if hasNext {
					return pagerNext, nil
				}
				if _, err := fmt.Fprintln(stderr, "no next page"); err != nil {
					return pagerQuit, err
				}
			case "p":
				if hasPrev {
					return pagerPrev, nil
				}
				if _, err := fmt.Fprintln(stderr, "no previous page"); err != nil {
					return pagerQuit, err
				}
			case "q":
				return pagerQuit, nil
			default:
				if _, err := fmt.Fprintln(stderr, "enter n for next, p for previous, or q to quit"); err != nil {
					return pagerQuit, err
				}
			}
			if errors.Is(rerr, io.EOF) {
				return pagerQuit, nil
			}
		}
	}
}

// endInteractive ends the interactive mode: it rolls back the open
// transaction, and returns the exit code for err.
func endInteractive(s *session, sys IO, err error) clidefs.ExitCode {
	if s.inTx() {
		rb := rolledBack(s)
		if err == nil {
			if _, werr := fmt.Fprintf(sys.Stderr, "\n%s: %v\n", sqlName, rb); werr != nil {
				return clidefs.ExitCode1
			}
		} else {
			err = errors.Join(err, rb)
		}
	}
	if err != nil {
		return fail(sys, sqlName, err)
	}
	return clidefs.ExitCode0
}
