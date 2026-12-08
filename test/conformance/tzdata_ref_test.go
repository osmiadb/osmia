package conformance

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// tzRefSource is an independent black-box reader of the IANA tzdata release
// tarball, used by conformance tests to verify server time-zone conversions
// without importing internal/tzdata.
type tzRefSource struct {
	Version string
	zones   map[string][]tzRefZoneLine
	links   map[string]string
	targets map[string]string
	rules   map[string][]tzRefRule
}

type tzRefChange struct {
	At     int64
	Offset int64
}

type tzRefZone struct {
	Initial int64
	Changes []tzRefChange
}

var loadTZRef = sync.OnceValues(loadTZRefOnce)

var tzRefMainFiles = []string{
	"africa", "antarctica", "asia", "australasia", "europe", "northamerica",
	"southamerica", "etcetera", "factory", "backward",
}

func (s *tzRefSource) Names() []string {
	names := make([]string, 0, len(s.zones)+len(s.links))
	for n := range s.zones {
		names = append(names, n)
	}
	for n := range s.links {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

func (s *tzRefSource) Zone(name string, lastYear int64) (tzRefZone, error) {
	zone := name
	if target, ok := s.links[name]; ok {
		zone = s.end(target)
	}
	lines, ok := s.zones[zone]
	if !ok {
		return tzRefZone{}, fmt.Errorf("the release has no zone %q", name)
	}
	initial, raw, err := s.transitions(lines, lastYear)
	if err != nil {
		return tzRefZone{}, fmt.Errorf("zone %s: %w", zone, err)
	}
	z := tzRefZone{Initial: initial}
	end := tzRefDaysFromCivil(lastYear+1, 1, 1) * tzRefSecondsPerDay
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

func (s *tzRefSource) end(target string) string {
	for range len(s.targets) {
		next, ok := s.targets[target]
		if !ok {
			break
		}
		target = next
	}
	return target
}

func (z tzRefZone) OffsetAt(t int64) int64 {
	i := z.index(t)
	if i == 0 {
		return z.Initial
	}
	return z.Changes[i-1].Offset
}

func (z tzRefZone) index(t int64) int {
	i, _ := slices.BinarySearchFunc(z.Changes, t, func(c tzRefChange, t int64) int {
		if c.At <= t {
			return -1
		}
		return 1
	})
	return i
}

func (z tzRefZone) Instants(wall int64) []int64 {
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

func (z tzRefZone) Jump(wall int64) (at int64, ok bool) {
	before := z.Initial
	for _, c := range z.Changes {
		if c.At+before <= wall && wall < c.At+c.Offset {
			return c.At, true
		}
		before = c.Offset
	}
	return 0, false
}

type tzRefRule struct {
	from, to int64
	on       tzRefDay
	at       tzRefClock
	save     int64
}

type tzRefZoneLine struct {
	stdoff   int64
	rules    string
	save     int64
	hasUntil bool
	until    struct {
		year  int64
		month int64
		on    tzRefDay
		at    tzRefClock
	}
}

type tzRefDay struct {
	kind    tzRefDayKind
	dom     int64
	weekday int64
}

type tzRefDayKind uint8

const (
	tzRefDayOfMonth tzRefDayKind = iota
	tzRefWeekdayOnOrAfter
	tzRefWeekdayOnOrBefore
)

type tzRefClock struct {
	seconds int64
	kind    tzRefClockKind
}

type tzRefClockKind uint8

const (
	tzRefWall tzRefClockKind = iota
	tzRefStandard
	tzRefUniversal
)

func (c tzRefClock) offset(stdoff, save int64) int64 {
	switch c.kind {
	case tzRefUniversal:
		return 0
	case tzRefStandard:
		return stdoff
	case tzRefWall:
	}
	return stdoff + save
}

const tzRefSecondsPerDay = 86400

func loadTZRefOnce() (*tzRefSource, error) {
	tarball, err := os.ReadFile(filepath.Join("..", "..", "internal", "tzdata", "tzdatatest", "testdata", "tzdata.tar.gz"))
	if err != nil {
		return nil, err
	}
	files, err := tzRefUntar(tarball)
	if err != nil {
		return nil, err
	}
	s := &tzRefSource{
		Version: strings.TrimSpace(string(files["version"])),
		zones:   map[string][]tzRefZoneLine{},
		links:   map[string]string{},
		targets: map[string]string{},
		rules:   map[string][]tzRefRule{},
	}
	packrat := map[string]bool{}
	for line := range strings.Lines(string(files["zone.tab"])) {
		if f := strings.Fields(line); len(f) >= 3 && !strings.HasPrefix(f[0], "#") {
			packrat[f[2]] = true
		}
	}
	for _, name := range append(slices.Clone(tzRefMainFiles), "backzone") {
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

func tzRefUntar(tarball []byte) (map[string][]byte, error) {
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

func (s *tzRefSource) read(file string, data []byte, packrat map[string]bool) error {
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

func (s *tzRefSource) addRule(f []string) error {
	if len(f) != 10 {
		return fmt.Errorf("a Rule line has %d fields", len(f))
	}
	var r tzRefRule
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
	month, err := tzRefParseMonth(f[5])
	if err != nil {
		return err
	}
	if r.on, err = tzRefParseDay(f[6], month); err != nil {
		return err
	}
	r.on.dom += month * 100
	if r.at, err = tzRefParseClock(f[7]); err != nil {
		return err
	}
	if r.save, err = tzRefHMS(strings.TrimRight(f[8], "sd")); err != nil {
		return err
	}
	s.rules[f[1]] = append(s.rules[f[1]], r)
	return nil
}

func (s *tzRefSource) addZoneLine(zone string, f []string) (continues bool, err error) {
	if len(f) < 3 || len(f) > 7 {
		return false, fmt.Errorf("a zone line has %d fields after the name", len(f))
	}
	var z tzRefZoneLine
	if z.stdoff, err = tzRefHMS(f[0]); err != nil {
		return false, err
	}
	switch r := f[1]; {
	case r == "-":
	case r[0] == '-' || ('0' <= r[0] && r[0] <= '9'):
		if z.save, err = tzRefHMS(strings.TrimRight(r, "sd")); err != nil {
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
			if u.month, err = tzRefParseMonth(f[4]); err != nil {
				return false, err
			}
		}
		if len(f) > 5 {
			if u.on, err = tzRefParseDay(f[5], u.month); err != nil {
				return false, err
			}
		}
		if len(f) > 6 {
			if u.at, err = tzRefParseClock(f[6]); err != nil {
				return false, err
			}
		}
	}
	s.zones[zone] = append(s.zones[zone], z)
	return z.hasUntil, nil
}

var (
	tzRefMonthNames   = []string{"January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"}
	tzRefWeekdayNames = []string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"}
	tzRefDaysInMonth  = []int64{31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
)

func tzRefLookup(word string, names []string) (int64, error) {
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

func tzRefParseMonth(s string) (int64, error) {
	m, err := tzRefLookup(s, tzRefMonthNames)
	return m + 1, err
}

func tzRefParseDay(s string, month int64) (tzRefDay, error) {
	if w, ok := strings.CutPrefix(s, "last"); ok {
		wd, err := tzRefLookup(w, tzRefWeekdayNames)
		return tzRefDay{kind: tzRefWeekdayOnOrBefore, dom: tzRefDaysInMonth[month-1], weekday: wd}, err
	}
	var d tzRefDay
	name, n, ok := strings.Cut(s, ">=")
	if ok {
		d.kind = tzRefWeekdayOnOrAfter
	} else if name, n, ok = strings.Cut(s, "<="); ok {
		d.kind = tzRefWeekdayOnOrBefore
	} else {
		n = s
	}
	if ok {
		wd, err := tzRefLookup(name, tzRefWeekdayNames)
		if err != nil {
			return tzRefDay{}, err
		}
		d.weekday = wd
	}
	dom, err := strconv.ParseInt(n, 10, 64)
	if err != nil || dom < 1 || dom > tzRefDaysInMonth[month-1] {
		return tzRefDay{}, fmt.Errorf("the day %q is not a day of the month", s)
	}
	d.dom = dom
	return d, nil
}

func tzRefParseClock(s string) (tzRefClock, error) {
	c := tzRefClock{kind: tzRefWall}
	if n := len(s); n > 0 {
		switch s[n-1] {
		case 'w':
			s = s[:n-1]
		case 's':
			c.kind, s = tzRefStandard, s[:n-1]
		case 'u', 'g', 'z':
			c.kind, s = tzRefUniversal, s[:n-1]
		}
	}
	var err error
	c.seconds, err = tzRefHMS(s)
	return c, err
}

func tzRefHMS(s string) (int64, error) {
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

func (d tzRefDay) days(year, month int64) int64 {
	dom := d.dom
	if month == 2 && dom == 29 && !tzRefIsLeap(year) {
		dom = 28
	}
	days := tzRefDaysFromCivil(year, month, 1) + dom - 1
	if d.kind == tzRefDayOfMonth {
		return days
	}
	for tzRefWeekday(days) != d.weekday {
		if d.kind == tzRefWeekdayOnOrAfter {
			days++
		} else {
			days--
		}
	}
	return days
}

func (r tzRefRule) local(year int64) int64 {
	month := r.on.dom / 100
	d := r.on
	d.dom %= 100
	return d.days(year, month)*tzRefSecondsPerDay + r.at.seconds
}

func (s *tzRefSource) transitions(lines []tzRefZoneLine, lastYear int64) (int64, []tzRefChange, error) {
	if lines[0].rules != "" {
		return 0, nil, errors.New("the first line of the zone has rules")
	}
	initial := lines[0].stdoff + lines[0].save
	var out []tzRefChange
	var start int64
	for i, z := range lines {
		useStart := i > 0
		useUntil := z.hasUntil
		var untilLocal int64
		if useUntil {
			untilLocal = z.until.on.days(z.until.year, z.until.month)*tzRefSecondsPerDay + z.until.at.seconds
		}
		save := int64(0)
		startOffset := z.stdoff
		if z.rules == "" {
			save = z.save
			if useStart {
				out = append(out, tzRefChange{start, z.stdoff + save})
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
					out = append(out, tzRefChange{at, z.stdoff + save})
				}
			}
			if useStart {
				out = append(out, tzRefChange{start, startOffset})
			}
		}
		if useUntil {
			start = untilLocal - z.until.at.offset(z.stdoff, save)
		}
	}
	slices.SortStableFunc(out, func(a, b tzRefChange) int {
		switch {
		case a.At < b.At:
			return -1
		case a.At > b.At:
			return 1
		}
		return 0
	})
	return initial, tzRefMerge(initial, out), nil
}

func tzRefMerge(initial int64, in []tzRefChange) []tzRefChange {
	var out []tzRefChange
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

func tzRefIsLeap(y int64) bool { return y%4 == 0 && (y%100 != 0 || y%400 == 0) }

func tzRefWeekday(days int64) int64 { return ((days+4)%7 + 7) % 7 }

func tzRefDaysFromCivil(y, m, d int64) int64 {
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
