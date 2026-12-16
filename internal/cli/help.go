package cli

import (
	"fmt"
	"io"
	"slices"
	"strings"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
)

const helpName = "osmia help"

// runHelp runs osmia help. With no words, it writes the usage of the binary:
// the flags of the server and the commands. With the words of a command, it
// writes the help of that command, also of a command that the binary does
// not implement. With the first word of commands, such as dlq, it writes the
// commands that begin with that word. --help or -h among the arguments asks
// for the usage, whatever the other arguments are.
func runHelp(args []string, sys IO) clidefs.ExitCode {
	if asksHelp(optionTakesValue(nil), args) {
		return writeHelp(sys, helpName, writeUsage)
	}
	var words []string
	for _, a := range args {
		if strings.HasPrefix(a, "-") {
			name, _, _ := strings.Cut(a, "=")
			return fail(sys, helpName, usagef("osmia help has no flag %s", name))
		}
		words = append(words, a)
	}
	if len(words) == 0 {
		return writeHelp(sys, helpName, writeUsage)
	}
	if cmd, rest, ok := find(words); ok && len(rest) == 0 {
		return writeHelp(sys, helpName, helpOf(cmd))
	}
	if len(words) == 1 && len(commandsUnder(words)) > 0 {
		return writeHelp(sys, helpName, func(w io.Writer) error { return writeGroupHelp(w, words[0]) })
	}
	return fail(sys, helpName, usagef("%q is not a command", strings.Join(words, " ")))
}

// runGroup runs the first word of commands, such as "osmia dlq", which is not
// a command itself. With --help or -h it writes the commands that begin with
// the word. args are the arguments of the process.
func runGroup(args []string, sys IO) clidefs.ExitCode {
	if len(args) == 0 {
		return fail(sys, "osmia", usagef("no command is given"))
	}
	under := commandsUnder(args[:1])
	if len(under) == 0 {
		return fail(sys, "osmia", usagef("%q is not a command", args[0]))
	}
	if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
		return fail(sys, "osmia", usagef("%q is not a command", args[0]+" "+args[1]))
	}
	name := "osmia " + args[0]
	if asksHelp(optionTakesValue(nil), args[1:]) {
		return writeHelp(sys, name, func(w io.Writer) error { return writeGroupHelp(w, args[0]) })
	}
	names := make([]string, len(under))
	for i, c := range under {
		names[i] = c.Name()
	}
	return fail(sys, name, usagef("%q is not a command, and the commands that begin with it are %s", args[0], strings.Join(names, ", ")))
}

// isHelpFlag says whether arg asks for help in the place of a flag.
func isHelpFlag(arg string) bool { return arg == "--help" || arg == "-h" }

// asksHelp says whether args, the arguments after the words of a command,
// ask for its help: whether --help or -h is in the place of a flag. The
// argument after a flag for which takesValue is true is the value of that
// flag, so it does not ask for help.
func asksHelp(takesValue func(name string) bool, args []string) bool {
	for i := 0; i < len(args); i++ {
		if isHelpFlag(args[i]) {
			return true
		}
		if name, _, hasValue := strings.Cut(args[i], "="); !hasValue && takesValue(name) {
			i++
		}
	}
	return false
}

// optionTakesValue says whether name is an option of options that takes its
// value from the next argument.
func optionTakesValue(options []clidefs.Option) func(string) bool {
	return func(name string) bool {
		o, ok := findOption(options, name)
		return ok && o.Kind() != clidefs.OptionKindBool
	}
}

// writeHelp writes the help that write makes to the standard output, and
// returns the exit code. name is the command, for the error of the write.
func writeHelp(sys IO, name string, write func(io.Writer) error) clidefs.ExitCode {
	if err := write(sys.Stdout); err != nil {
		return fail(sys, name, err)
	}
	return clidefs.ExitCode0
}

// helpOf returns the function that writes the help of cmd.
func helpOf(cmd clidefs.Command) func(io.Writer) error {
	if b, ok := built(cmd); ok {
		return b.help
	}
	return func(w io.Writer) error { return writeCommandHelp(w, cmd) }
}

// commandsUnder returns the commands whose words begin with words, and have
// more words.
func commandsUnder(words []string) []clidefs.Command {
	var out []clidefs.Command
	for _, c := range clidefs.Commands() {
		w := c.Words()
		if len(w) > len(words) && slices.Equal(w[:len(words)], words) {
			out = append(out, c)
		}
	}
	return out
}

// usageOf returns the words and the arguments of cmd, such as "jobs wait
// <id>".
func usageOf(cmd clidefs.Command) string {
	return strings.Join(append([]string{cmd.Name()}, cmd.Arguments()...), " ")
}

// writeUsage writes the usage of the binary: the flags of the server, and the
// commands of the CLI.
func writeUsage(w io.Writer) error {
	var flags, commands []helpRow
	for _, f := range serverflags.All() {
		usage := f.Name()
		if f.Kind() != serverflags.KindBool {
			usage += " <" + strings.ReplaceAll(strings.ToLower(f.Kind().String()), " ", "-") + ">"
		}
		text := f.Description()
		if def, ok := f.Default(); ok {
			text += " (default: " + def + ")"
		} else if same, ok := f.SameAs(); ok {
			text += " (default: the value of " + same.Name() + ")"
		}
		flags = append(flags, helpRow{usage, text})
	}
	flags = append(flags, helpRow{"--help, -h", "Show this help message"})
	for _, c := range clidefs.Commands() {
		commands = append(commands, helpRow{usageOf(c), c.Description()})
	}
	var b strings.Builder
	b.WriteString("Usage:\n")
	writeRows(&b, []helpRow{
		{"osmia [flags]", "Run the server"},
		{"osmia <command> [arguments]", "Run a command"},
		{"osmia help [<command>]", "Show the help of a command"},
	})
	b.WriteString("\nFlags of the server:\n")
	writeRows(&b, flags)
	b.WriteString("\nCommands:\n")
	writeRows(&b, commands)
	_, err := io.WriteString(w, b.String())
	return err
}

// writeCommandHelp writes the help of a command that the binary does not
// implement, from its definition.
func writeCommandHelp(w io.Writer, cmd clidefs.Command) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: osmia %s [flags]\n\n%s.\nThis binary does not implement osmia %s.\n", usageOf(cmd), cmd.Description(), cmd.Name())
	if under := commandsUnder(cmd.Words()); len(under) > 0 {
		b.WriteString("\nCommands:\n")
		writeCommandRows(&b, under)
	}
	if len(cmd.Options()) > 0 {
		writeCommonOptions(&b, cmd)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// writeGroupHelp writes the commands that begin with word.
func writeGroupHelp(w io.Writer, word string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: osmia %s <command> [arguments]\n\nCommands:\n", word)
	writeCommandRows(&b, commandsUnder([]string{word}))
	fmt.Fprintf(&b, "\nRun \"osmia help %s <command>\" for the help of a command.\n", word)
	_, err := io.WriteString(w, b.String())
	return err
}

func writeCommandRows(b *strings.Builder, cmds []clidefs.Command) {
	rows := make([]helpRow, len(cmds))
	for i, c := range cmds {
		rows[i] = helpRow{usageOf(c), c.Description()}
	}
	writeRows(b, rows)
}

// helpRow is one line of a list in a help: a usage and what it does.
type helpRow struct{ usage, text string }

// writeRows writes rows with their texts in one column.
func writeRows(b *strings.Builder, rows []helpRow) {
	width := 0
	for _, r := range rows {
		width = max(width, len(r.usage))
	}
	for _, r := range rows {
		fmt.Fprintf(b, "  %-*s  %s\n", width, r.usage, r.text)
	}
}
