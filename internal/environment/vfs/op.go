package vfs

import "fmt"

// OpKind is the kind of an Op.
type OpKind int

const (
	// OpCreate made a new empty file at Path.
	OpCreate OpKind = iota + 1
	// OpMkdir made a new empty directory at Path.
	OpMkdir
	// OpWrite wrote Data to the file at Offset.
	OpWrite
	// OpTruncate changed the size of the file to Offset.
	OpTruncate
	// OpLink made NewPath a second name of the file at Path.
	OpLink
	// OpRename moved the file or the directory at Path to NewPath.
	OpRename
	// OpRemove removed the name Path.
	OpRemove
	// OpSync synced the file.
	OpSync
	// OpSyncDir synced the directory at Path.
	OpSyncDir
	// OpSyncFailed is a sync of the file that failed.
	OpSyncFailed
)

// String returns the name of the kind.
func (k OpKind) String() string {
	switch k {
	case OpCreate:
		return "create"
	case OpMkdir:
		return "mkdir"
	case OpWrite:
		return "write"
	case OpTruncate:
		return "truncate"
	case OpLink:
		return "link"
	case OpRename:
		return "rename"
	case OpRemove:
		return "remove"
	case OpSync:
		return "sync"
	case OpSyncDir:
		return "syncdir"
	case OpSyncFailed:
		return "syncfailed"
	}
	return fmt.Sprintf("OpKind(%d)", int(k))
}

// Op is one operation that changed a disk in memory, or that made changes
// durable. Reads, opens, and locks of existing files change nothing, and are
// not operations.
type Op struct {
	Kind OpKind
	// Path is the clean absolute path that the operation names. For a write,
	// a truncate, and a sync of a file, it is the path that opened the file.
	Path string
	// NewPath is the clean absolute path of the new name of a link and of a
	// rename.
	NewPath string
	// Offset is the offset of a write, and the new size of a truncate.
	Offset int64
	// Data is the data of a write.
	Data []byte

	// node is the file or the directory that the operation makes, changes,
	// names, or syncs. A node keeps its number across renames.
	node uint64
	// dir is the directory that holds the name Path, for an operation on a
	// name.
	dir uint64
	// newDir is the directory that holds the name NewPath.
	newDir uint64
}

// String describes the operation.
func (o Op) String() string {
	switch o.Kind {
	case OpWrite:
		return fmt.Sprintf("write %s at %d, %d bytes", o.Path, o.Offset, len(o.Data))
	case OpTruncate:
		return fmt.Sprintf("truncate %s to %d", o.Path, o.Offset)
	case OpLink, OpRename:
		return fmt.Sprintf("%s %s to %s", o.Kind, o.Path, o.NewPath)
	case OpCreate, OpMkdir, OpRemove, OpSync, OpSyncDir, OpSyncFailed:
		return fmt.Sprintf("%s %s", o.Kind, o.Path)
	}
	return fmt.Sprintf("%s %s", o.Kind, o.Path)
}
