// Package tzdatatest reads the source files of the IANA release that
// package tzdata embeds, and computes the offset of each zone from them.
// It is a second reading of the same release: the tests compare the
// embedded data, and the code that uses it, with this one.
//
// The source files are the release tarball in testdata. The reading follows
// the rules of zic, the compiler of the release, as Go builds zoneinfo.zip:
// the files of the main data, and the Zone lines of the file backzone for
// the names that zone.tab lists. It computes offsets only. It does not
// compute abbreviations or whether a time is daylight saving time.
package tzdatatest

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
)

//go:embed testdata/tzdata.tar.gz
var tarball []byte

// mainFiles are the files of the main data, in the order of the Makefile
// of the release. backzone is read after them.
var mainFiles = []string{
	"africa", "antarctica", "asia", "australasia", "europe", "northamerica",
	"southamerica", "etcetera", "factory", "backward",
}

// Source is the zones and the links of the release.
type Source struct {
	// Version is the version of the release, such as "2026c".
	Version string
	zones   map[string][]zoneLine
	// links maps the name of each link to its target.
	links map[string]string
	// targets maps the name of each Link line that the reading has seen to
	// its target, also after a later Zone line has overridden the link.
	targets map[string]string
	rules   map[string][]rule
}

// Change is a change of the offset of a zone.
type Change struct {
	// At is the instant of the change, in Unix seconds.
	At int64
	// Offset is the offset from UTC in seconds from At on.
	Offset int64
}

// Load returns the source of the release. It reads the release once.
var Load = sync.OnceValues(load)

// Names returns the name of each zone and each link, sorted.
func (s *Source) Names() []string {
	names := append(slices.Sorted(maps.Keys(s.zones)), slices.Sorted(maps.Keys(s.links))...)
	slices.Sort(names)
	return names
}

// Zone is the offsets of one zone up to a year.
type Zone struct {
	// Initial is the offset from UTC in seconds before the first change.
	Initial int64
	// Changes are the changes in the order of time. Each has an offset
	// that differs from the offset before it.
	Changes []Change
}

// Zone returns the offsets of the zone or link name before the year
// lastYear+1 begins in UTC.
func (s *Source) Zone(name string, lastYear int64) (Zone, error) {
	zone := name
	if target, ok := s.links[name]; ok {
		zone = s.end(target)
	}
	lines, ok := s.zones[zone]
	if !ok {
		return Zone{}, fmt.Errorf("the release has no zone %q", name)
	}
	initial, raw, err := s.transitions(lines, lastYear)
	if err != nil {
		return Zone{}, fmt.Errorf("zone %s: %w", zone, err)
	}
	z := Zone{Initial: initial}
	end := daysFromCivil(lastYear+1, 1, 1) * secondsPerDay
	offset := initial
	for _, t := range raw {
		if t.At >= end {
			break
		}
		if t.Offset != offset {
			z.Changes = append(z.Changes, t)
			offset = t.Offset
		}
	}
	return z, nil
}

// end returns the target at the end of the chain of links from target, as
// the build of the release shortens chains of links. The chain follows
// every Link line, also one that a later Zone line overrides: the build
// does so, and some links of the data depend on it.
func (s *Source) end(target string) string {
	for range len(s.targets) {
		next, ok := s.targets[target]
		if !ok {
			break
		}
		target = next
	}
	return target
}

// OffsetAt returns the offset at the instant t, in Unix seconds.
func (z Zone) OffsetAt(t int64) int64 {
	i := z.index(t)
	if i == 0 {
		return z.Initial
	}
	return z.Changes[i-1].Offset
}

// index returns the number of changes at or before the instant t.
func (z Zone) index(t int64) int {
	i, _ := slices.BinarySearchFunc(z.Changes, t, func(c Change, t int64) int {
		if c.At <= t {
			return -1
		}
		return 1
	})
	return i
}

// Instants returns the instants, in Unix seconds and in order, at which the
// clock of the zone reads wall: the instants u at which u plus the offset
// at u is wall. wall is in seconds since 1970-01-01T00:00:00 of the clock.
func (z Zone) Instants(wall int64) []int64 {
	var found []int64
	offset := z.Initial
	start := int64(math.MinInt64)
	for i := 0; i <= len(z.Changes); i++ {
		end := int64(math.MaxInt64)
		if i < len(z.Changes) {
			end = z.Changes[i].At
		}
		if u := wall - offset; start <= u && u < end {
			found = append(found, u)
		}
		if i < len(z.Changes) {
			start, offset = z.Changes[i].At, z.Changes[i].Offset
		}
	}
	return found
}

// Jump returns the instant at which the clock of the zone jumps over wall:
// the instant of the change before which the clock reads a time before
// wall, and after which it reads a time after wall. ok is false when the
// clock does not jump over wall.
func (z Zone) Jump(wall int64) (at int64, ok bool) {
	before := z.Initial
	for _, c := range z.Changes {
		if c.At+before <= wall && wall < c.At+c.Offset {
			return c.At, true
		}
		before = c.Offset
	}
	return 0, false
}

// rule is a Rule line.
type rule struct {
	from, to int64
	on       day
	at       clock
	save     int64
}

// zoneLine is a Zone line or one of its continuation lines.
type zoneLine struct {
	stdoff int64
	// rules is the name of the rules, or "" when the line has a fixed
	// save.
	rules string
	save  int64
	// hasUntil is false on the last line.
	hasUntil bool
	until    struct {
		year  int64
		month int64
		on    day
		at    clock
	}
}

// day is a day of a month in a Rule or an UNTIL: the day dom, or the first
// weekday on or after dom (geq), or the last weekday on or before dom.
type day struct {
	kind    dayKind
	dom     int64
	weekday int64
}

type dayKind uint8

const (
	dayOfMonth dayKind = iota
	weekdayOnOrAfter
	weekdayOnOrBefore
)

// clock is a time of day in a Rule or an UNTIL, with the clock that reads
// it: the wall clock, standard time, or UT.
type clock struct {
	seconds int64
	kind    clockKind
}

type clockKind uint8

const (
	wall clockKind = iota
	standard
	universal
)

// offset returns the difference between the clock of c and UT, when the
// standard offset is stdoff and the saved time is save.
func (c clock) offset(stdoff, save int64) int64 {
	switch c.kind {
	case universal:
		return 0
	case standard:
		return stdoff
	case wall:
	}
	return stdoff + save
}

const secondsPerDay = 86400

func load() (*Source, error) {
	files, err := untar()
	if err != nil {
		return nil, err
	}
	s := &Source{
		Version: strings.TrimSpace(string(files["version"])),
		zones:   map[string][]zoneLine{},
		links:   map[string]string{},
		targets: map[string]string{},
		rules:   map[string][]rule{},
	}
	packrat := map[string]bool{}
	for line := range strings.Lines(string(files["zone.tab"])) {
		if f := strings.Fields(line); len(f) >= 3 && !strings.HasPrefix(f[0], "#") {
			packrat[f[2]] = true
		}
	}
	for _, name := range append(slices.Clone(mainFiles), "backzone") {
		data, ok := files[name]
		if !ok {
			return nil, fmt.Errorf("the release has no file %s", name)
		}
		if err := s.read(name, data, packrat); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
	}
	return s, nil
}

// untar returns the files of the tarball by name.
func untar() (map[string][]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(tarball))
	if err != nil {
		return nil, err
	}
	files := map[string][]byte{}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return files, nil
		}
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			return nil, err
		}
		files[h.Name] = data
	}
}

// read reads the lines of one file. In backzone, it skips each Zone line
// whose name packrat does not have, with its continuation lines and the
// lines after it up to the next Zone line, except Rule lines.
func (s *Source) read(file string, data []byte, packrat map[string]bool) error {
	sc := bufio.NewScanner(bytes.NewReader(data))
	var zone string
	continues := false
	ignored := false
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		line = strings.TrimPrefix(line, "#PACKRATLIST zone.tab ")
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if strings.ContainsRune(line, '"') {
			return fmt.Errorf("line %d: quoted fields are not read", n)
		}
		if fields[0] == "Zone" && file == "backzone" {
			ignored = !packrat[fields[1]]
		}
		if ignored && fields[0] != "Rule" {
			continue
		}
		var err error
		switch {
		case fields[0] == "Rule":
			err = s.addRule(fields)
		case fields[0] == "Zone":
			if len(fields) < 5 {
				return fmt.Errorf("line %d: a Zone line has %d fields", n, len(fields))
			}
			zone = fields[1]
			if _, dup := s.zones[zone]; dup {
				return fmt.Errorf("line %d: the zone %s is defined twice", n, zone)
			}
			// A Zone line overrides a link of the same name before it.
			delete(s.links, zone)
			continues, err = s.addZoneLine(zone, fields[2:])
		case fields[0] == "Link":
			if len(fields) != 3 {
				return fmt.Errorf("line %d: a Link line has %d fields", n, len(fields))
			}
			if _, dup := s.zones[fields[2]]; dup {
				return fmt.Errorf("line %d: the link %s has the name of a zone", n, fields[2])
			}
			s.links[fields[2]] = fields[1]
			s.targets[fields[2]] = fields[1]
		case continues:
			continues, err = s.addZoneLine(zone, fields)
		default:
			err = errors.New("the line is not a Rule, Zone, Link, or continuation line")
		}
		if err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
	}
	return sc.Err()
}

// addRule adds a Rule line: Rule NAME FROM TO - IN ON AT SAVE LETTER/S.
func (s *Source) addRule(f []string) error {
	if len(f) != 10 {
		return fmt.Errorf("a Rule line has %d fields", len(f))
	}
	var r rule
	var err error
	if r.from, err = strconv.ParseInt(f[2], 10, 64); err != nil {
		return err
	}
	switch f[3] {
	case "only":
		r.to = r.from
	case "max":
		r.to = math.MaxInt64
	default:
		if r.to, err = strconv.ParseInt(f[3], 10, 64); err != nil {
			return err
		}
	}
	if f[4] != "-" {
		return fmt.Errorf("the TYPE field is %q", f[4])
	}
	month, err := parseMonth(f[5])
	if err != nil {
		return err
	}
	if r.on, err = parseDay(f[6], month); err != nil {
		return err
	}
	// The month is a part of each time of the rule: keep it in the day.
	r.on.dom += month * 100
	if r.at, err = parseClock(f[7]); err != nil {
		return err
	}
	if r.save, err = hms(strings.TrimRight(f[8], "sd")); err != nil {
		return err
	}
	s.rules[f[1]] = append(s.rules[f[1]], r)
	return nil
}

// addZoneLine adds the fields STDOFF RULES FORMAT [UNTIL] of a Zone line or a
// continuation line. continues says that a continuation line follows.
func (s *Source) addZoneLine(zone string, f []string) (continues bool, err error) {
	if len(f) < 3 || len(f) > 7 {
		return false, fmt.Errorf("a zone line has %d fields after the name", len(f))
	}
	var z zoneLine
	if z.stdoff, err = hms(f[0]); err != nil {
		return false, err
	}
	switch r := f[1]; {
	case r == "-":
	case r[0] == '-' || ('0' <= r[0] && r[0] <= '9'):
		if z.save, err = hms(strings.TrimRight(r, "sd")); err != nil {
			return false, err
		}
	default:
		z.rules = r
	}
	if len(f) > 3 {
		z.hasUntil = true
		u := &z.until
		if u.year, err = strconv.ParseInt(f[3], 10, 64); err != nil {
			return false, err
		}
		u.month, u.on.dom = 1, 1
		if len(f) > 4 {
			if u.month, err = parseMonth(f[4]); err != nil {
				return false, err
			}
		}
		if len(f) > 5 {
			if u.on, err = parseDay(f[5], u.month); err != nil {
				return false, err
			}
		}
		if len(f) > 6 {
			if u.at, err = parseClock(f[6]); err != nil {
				return false, err
			}
		}
	}
	s.zones[zone] = append(s.zones[zone], z)
	return z.hasUntil, nil
}

var monthNames = []string{"January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"}

var weekdayNames = []string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"}

// lookup returns the index of the name in names that word begins, ignoring
// case. word must name one only.
func lookup(word string, names []string) (int64, error) {
	found := int64(-1)
	for i, n := range names {
		if len(word) > 0 && len(word) <= len(n) && strings.EqualFold(word, n[:len(word)]) {
			if found >= 0 {
				return 0, fmt.Errorf("%q names more than one", word)
			}
			found = int64(i)
		}
	}
	if found < 0 {
		return 0, fmt.Errorf("%q names nothing", word)
	}
	return found, nil
}

func parseMonth(s string) (int64, error) {
	m, err := lookup(s, monthNames)
	return m + 1, err
}

// parseDay parses a day of the month: 5, lastSun, Sun>=8, or Sun<=25.
func parseDay(s string, month int64) (day, error) {
	if w, ok := strings.CutPrefix(s, "last"); ok {
		wd, err := lookup(w, weekdayNames)
		// The last weekday of February in a leap year is on or before the
		// 29th; days resolves the 29th of a common year to the 28th.
		return day{kind: weekdayOnOrBefore, dom: daysInMonth[month-1], weekday: wd}, err
	}
	var d day
	name, n, ok := strings.Cut(s, ">=")
	if ok {
		d.kind = weekdayOnOrAfter
	} else if name, n, ok = strings.Cut(s, "<="); ok {
		d.kind = weekdayOnOrBefore
	} else {
		n = s
	}
	if ok {
		wd, err := lookup(name, weekdayNames)
		if err != nil {
			return day{}, err
		}
		d.weekday = wd
	}
	dom, err := strconv.ParseInt(n, 10, 64)
	if err != nil || dom < 1 || dom > daysInMonth[month-1] {
		return day{}, fmt.Errorf("the day %q is not a day of the month", s)
	}
	d.dom = dom
	return d, nil
}

// daysInMonth is the number of days of each month in a leap year.
var daysInMonth = []int64{31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}

// parseClock parses a time of day with its suffix: w or none for the wall
// clock, s for standard time, and u, g, or z for UT.
func parseClock(s string) (clock, error) {
	c := clock{kind: wall}
	if n := len(s); n > 0 {
		switch s[n-1] {
		case 'w':
			s = s[:n-1]
		case 's':
			c.kind, s = standard, s[:n-1]
		case 'u', 'g', 'z':
			c.kind, s = universal, s[:n-1]
		}
	}
	var err error
	c.seconds, err = hms(s)
	return c, err
}

// hms parses [-]hh[:mm[:ss[.fraction]]] in seconds. It rounds a fraction of
// a second to the nearest second, and a half to the even second.
func hms(s string) (int64, error) {
	if s == "-" || s == "" {
		return 0, nil
	}
	sign := int64(1)
	if rest, ok := strings.CutPrefix(s, "-"); ok {
		sign, s = -1, rest
	}
	parts := strings.Split(s, ":")
	if len(parts) > 3 {
		return 0, fmt.Errorf("the time %q has more than 3 parts", s)
	}
	var frac string
	if len(parts) == 3 {
		parts[2], frac, _ = strings.Cut(parts[2], ".")
	}
	total := int64(0)
	for i, p := range parts {
		n, err := strconv.ParseInt(p, 10, 64)
		if err != nil || n < 0 || (i > 0 && n >= 60 && (i != 2 || n != 60)) {
			return 0, fmt.Errorf("the time %q is not [-]hh[:mm[:ss]]", s)
		}
		total = total*60 + n
	}
	for range 3 - len(parts) {
		total *= 60
	}
	if frac != "" {
		rest := strings.TrimRight(frac[1:], "0")
		switch {
		case frac[0] > '5', frac[0] == '5' && rest != "", frac[0] == '5' && total%2 == 1:
			total++
		}
	}
	return sign * total, nil
}

// days returns the days since 1970-01-01 of the day d of the month month
// of the year.
func (d day) days(year, month int64) int64 {
	dom := d.dom
	if month == 2 && dom == 29 && !isLeap(year) {
		dom = 28
	}
	days := daysFromCivil(year, month, 1) + dom - 1
	if d.kind == dayOfMonth {
		return days
	}
	for weekday(days) != d.weekday {
		if d.kind == weekdayOnOrAfter {
			days++
		} else {
			days--
		}
	}
	return days
}

// local returns the time of the rule in the year, in seconds since
// 1970-01-01T00:00:00 of the clock of the rule.
func (r rule) local(year int64) int64 {
	month := r.on.dom / 100
	d := r.on
	d.dom %= 100
	return d.days(year, month)*secondsPerDay + r.at.seconds
}

// transitions returns the offset of the zone before its first transition,
// and its transitions in the order of time, as zic computes them.
func (s *Source) transitions(lines []zoneLine, lastYear int64) (int64, []Change, error) {
	if lines[0].rules != "" {
		return 0, nil, errors.New("the first line of the zone has rules")
	}
	initial := lines[0].stdoff + lines[0].save
	var out []Change
	var start int64
	for i, z := range lines {
		useStart := i > 0
		useUntil := z.hasUntil
		var untilLocal int64
		if useUntil {
			untilLocal = z.until.on.days(z.until.year, z.until.month)*secondsPerDay + z.until.at.seconds
		}
		save := int64(0)
		startOffset := z.stdoff
		if z.rules == "" {
			save = z.save
			if useStart {
				out = append(out, Change{start, z.stdoff + save})
			}
		} else {
			rules, ok := s.rules[z.rules]
			if !ok {
				return 0, nil, fmt.Errorf("no rules %s", z.rules)
			}
			first := int64(math.MaxInt64)
			for _, r := range rules {
				first = min(first, r.from)
			}
			last := lastYear
			if useUntil {
				last = min(last, z.until.year)
			}
			done := make([]bool, len(rules))
			for year := first; year <= last; year++ {
				for j, r := range rules {
					done[j] = year < r.from || year > r.to
				}
				for {
					k, at := -1, int64(0)
					for j, r := range rules {
						if done[j] {
							continue
						}
						t := r.local(year) - r.at.offset(z.stdoff, save)
						if k < 0 || t < at {
							k, at = j, t
						} else if t == at {
							return 0, nil, errors.New("two rules for one instant")
						}
					}
					if k < 0 {
						break
					}
					done[k] = true
					if useUntil && at >= untilLocal-z.until.at.offset(z.stdoff, save) {
						break
					}
					save = rules[k].save
					if useStart && at == start {
						useStart = false
					}
					if useStart && at < start {
						startOffset = z.stdoff + save
						continue
					}
					out = append(out, Change{at, z.stdoff + save})
				}
			}
			if useStart {
				out = append(out, Change{start, startOffset})
			}
		}
		if useUntil {
			start = untilLocal - z.until.at.offset(z.stdoff, save)
		}
	}
	slices.SortStableFunc(out, func(a, b Change) int {
		switch {
		case a.At < b.At:
			return -1
		case a.At > b.At:
			return 1
		}
		return 0
	})
	return initial, merge(initial, out), nil
}

// merge drops the transitions that zic drops: a transition whose local time
// is not after the local time of the transition before it.
func merge(initial int64, in []Change) []Change {
	var out []Change
	offsetBefore := func(i int) int64 {
		if i == 0 {
			return initial
		}
		return out[i-1].Offset
	}
	for _, t := range in {
		if n := len(out); n > 0 && t.At+out[n-1].Offset <= out[n-1].At+offsetBefore(n-1) {
			if t.Offset == offsetBefore(n-1) {
				out = out[:n-1]
			} else {
				out[n-1].Offset = t.Offset
			}
			continue
		}
		out = append(out, t)
	}
	return out
}

func isLeap(y int64) bool { return y%4 == 0 && (y%100 != 0 || y%400 == 0) }

// weekday returns the weekday of the days since 1970-01-01, with Sunday 0.
func weekday(days int64) int64 { return ((days+4)%7 + 7) % 7 }

// daysFromCivil returns the days since 1970-01-01 of a date of the
// proleptic Gregorian calendar.
func daysFromCivil(y, m, d int64) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	mp := (m + 9) % 12
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}
