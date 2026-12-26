package main

import (
	"archive/tar"
	"cmp"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	archivePrefix = "osmia-sdk-spec_"
	archiveSuffix = ".tar.gz"
	dirMode       = 0o755
	execFileMode  = 0o755
	dataFileMode  = 0o644
)

var epochUTC = time.Unix(0, 0).UTC()

type archiveEntry interface {
	isArchiveEntry()
	entryPath() string
}

type archiveDirEntry struct {
	relPath string
}

func (archiveDirEntry) isArchiveEntry()     {}
func (e archiveDirEntry) entryPath() string { return e.relPath }

type archiveFileEntry struct {
	relPath string
	absPath string
	size    int64
}

func (archiveFileEntry) isArchiveEntry()     {}
func (e archiveFileEntry) entryPath() string { return e.relPath }

// writeDeterministicTarGz writes all regular files under stageDir and their
// ancestor directories into <outDir>/osmia-sdk-spec_<ver>.tar.gz atomically
// with normalized tar (USTAR, epoch mtime, zero uid/gid/names, 0755 for dirs
// and bin/ files, 0644 otherwise) and gzip (OS=255, zero mtime, empty metadata)
// headers sorted lexicographically by clean relative path. Empty directories
// are omitted so checkouts without empty directories produce identical bytes.
func writeDeterministicTarGz(stageDir, outDir string, ver semver) (outPath string, err error) {
	entries, err := collectArchiveEntries(stageDir)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(outDir, dirMode); err != nil {
		return "", fmt.Errorf("create output directory %s: %w", outDir, err)
	}

	outPath = filepath.Join(outDir, archivePrefix+ver.String()+archiveSuffix)
	tmpFile, err := os.CreateTemp(outDir, "."+archivePrefix+"*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temporary archive in %s: %w", outDir, err)
	}
	tmpPath := tmpFile.Name()
	committed := false
	defer func() {
		if !committed {
			if rerr := os.Remove(tmpPath); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
				err = errors.Join(err, fmt.Errorf("remove temporary archive %s: %w", tmpPath, rerr))
			}
		}
	}()

	writeErr := streamTarGz(tmpFile, entries)
	closeErr := tmpFile.Close()
	if err = errors.Join(writeErr, closeErr); err != nil {
		return "", err
	}
	if err := os.Chmod(tmpPath, dataFileMode); err != nil {
		return "", fmt.Errorf("chmod temporary archive %s: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, outPath); err != nil {
		return "", fmt.Errorf("move archive into place at %s: %w", outPath, err)
	}
	committed = true
	return outPath, nil
}

func collectArchiveEntries(stageDir string) ([]archiveEntry, error) {
	dirs := map[string]bool{}
	var entries []archiveEntry
	err := filepath.WalkDir(stageDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == stageDir {
			return nil
		}
		rel, err := filepath.Rel(stageDir, p)
		if err != nil {
			return err
		}
		slash := filepath.ToSlash(rel)
		if !isCleanRelPath(slash) {
			return fmt.Errorf("invalid archive path %q", slash)
		}
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		mode := info.Mode()
		switch {
		case mode.IsDir():
			// Emit directory entries only as ancestors of regular files.
			return nil
		case mode.IsRegular():
			entries = append(entries, archiveFileEntry{
				relPath: slash,
				absPath: p,
				size:    info.Size(),
			})
			for dir := path.Dir(slash); dir != "." && !dirs[dir]; dir = path.Dir(dir) {
				dirs[dir] = true
				entries = append(entries, archiveDirEntry{relPath: dir})
			}
		default:
			return fmt.Errorf("unsupported non-regular entry %q (mode %s)", slash, mode)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Sort by raw relPath before adding trailing "/" for directories so parent
	// directories always precede their children even beside hyphenated names.
	slices.SortFunc(entries, func(a, b archiveEntry) int {
		return cmp.Compare(a.entryPath(), b.entryPath())
	})
	return entries, nil
}

func streamTarGz(w io.Writer, entries []archiveEntry) (err error) {
	gw, err := gzip.NewWriterLevel(w, gzip.DefaultCompression)
	if err != nil {
		return fmt.Errorf("create gzip writer: %w", err)
	}
	gw.Header = gzip.Header{OS: 255}
	tw := tar.NewWriter(gw)
	defer func() {
		err = errors.Join(err, tw.Close(), gw.Close())
	}()

	for _, entry := range entries {
		switch e := entry.(type) {
		case archiveDirEntry:
			hdr := &tar.Header{
				Format:   tar.FormatUSTAR,
				Typeflag: tar.TypeDir,
				Name:     e.relPath + "/",
				Mode:     dirMode,
				ModTime:  epochUTC,
			}
			if werr := tw.WriteHeader(hdr); werr != nil {
				return fmt.Errorf("write directory header %s: %w", e.relPath, werr)
			}
		case archiveFileEntry:
			mode := int64(dataFileMode)
			if strings.HasPrefix(e.relPath, "bin/") {
				mode = execFileMode
			}
			hdr := &tar.Header{
				Format:   tar.FormatUSTAR,
				Typeflag: tar.TypeReg,
				Name:     e.relPath,
				Size:     e.size,
				Mode:     mode,
				ModTime:  epochUTC,
			}
			if werr := tw.WriteHeader(hdr); werr != nil {
				return fmt.Errorf("write file header %s: %w", e.relPath, werr)
			}
			if cerr := writeFileContents(tw, e.absPath, e.relPath); cerr != nil {
				return cerr
			}
		}
	}
	return nil
}

func writeFileContents(dst io.Writer, absPath, relPath string) error {
	f, err := os.Open(absPath)
	if err != nil {
		return fmt.Errorf("open %s: %w", relPath, err)
	}
	_, copyErr := io.Copy(dst, f)
	closeErr := f.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		return fmt.Errorf("copy %s: %w", relPath, err)
	}
	return nil
}

func isCleanRelPath(s string) bool {
	if s == "" || strings.Contains(s, "\\") || path.IsAbs(s) {
		return false
	}
	cleaned := path.Clean(s)
	return cleaned == s && cleaned != "." && cleaned != ".." && !strings.HasPrefix(cleaned, "../")
}

func copyTree(srcDir, dstDir string, fileMode fs.FileMode) error {
	return filepath.WalkDir(srcDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(srcDir, p)
		if err != nil {
			return err
		}
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		dst := filepath.Join(dstDir, rel)
		switch {
		case info.Mode().IsDir():
			// Skip empty directories; copyRegularFile creates parents on demand.
			return nil
		case info.Mode().IsRegular():
			return copyRegularFile(p, dst, fileMode)
		default:
			return fmt.Errorf("unsupported non-regular entry %q (mode %s)", filepath.ToSlash(rel), info.Mode())
		}
	})
}

func copyRegularFile(src, dst string, mode fs.FileMode) error {
	info, err := os.Lstat(src)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s must be a regular file", src)
	}
	if err := os.MkdirAll(filepath.Dir(dst), dirMode); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return errors.Join(err, in.Close())
	}
	_, copyErr := io.Copy(out, in)
	chmodErr := out.Chmod(mode)
	err = errors.Join(copyErr, chmodErr, out.Close(), in.Close())
	return err
}
