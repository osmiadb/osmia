// Package tzdata holds the IANA Time Zone Database that the binary embeds,
// and finds the instants at which a wall clock reads a time.
//
// The DB never reads the zone files of the operating system, so the same
// binary gives the same results on every machine. The data is zoneinfo.zip
// as Go builds it from an IANA release, and version.txt holds the version
// of that release. README.md says how to replace them.
package tzdata

import (
	"archive/zip"
	_ "embed"
	"io"
	"strings"
	"sync"
	"time"
)

//go:embed zoneinfo.zip
var zoneinfo string

//go:embed version.txt
var version string

// Version returns the version of the IANA release that the binary embeds,
// such as "2026c".
func Version() string { return strings.TrimSpace(version) }

// files maps each name of the embedded data, such as "Asia/Tokyo", to its
// file.
var files = sync.OnceValue(func() map[string]*zip.File {
	r, err := zip.NewReader(strings.NewReader(zoneinfo), int64(len(zoneinfo)))
	if err != nil {
		// Invariant: zoneinfo.zip is embedded at build time and verified by package tests.
		panic("tzdata: the embedded zoneinfo.zip is not a zip file: " + err.Error())
	}
	m := make(map[string]*zip.File, len(r.File))
	for _, f := range r.File {
		m[f.Name] = f
	}
	return m
})

// locations caches each location that LoadLocation has read, by name, so
// that a name gives the same *time.Location every time.
var locations sync.Map

// LoadLocation returns the location of the IANA name, such as "Asia/Tokyo",
// from the embedded data only. ok is false when the data has no zone of
// that name. Names are case-sensitive. LoadLocation returns the same
// location for the same name every time.
func LoadLocation(name string) (loc *time.Location, ok bool) {
	if l, ok := locations.Load(name); ok {
		return l.(*time.Location), true
	}
	f := files()[name]
	if f == nil {
		return nil, false
	}
	l, err := read(name, f)
	if err != nil {
		// The tests read every zone of the embedded data, so a failure here
		// is a defect of the build.
		panic("tzdata: the embedded zone " + name + " is broken: " + err.Error())
	}
	actual, _ := locations.LoadOrStore(name, l)
	return actual.(*time.Location), true
}

// read reads the zone of the file f.
func read(name string, f *zip.File) (*time.Location, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(rc)
	if cerr := rc.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	return time.LoadLocationFromTZData(name, data)
}
