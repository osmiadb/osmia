package disk

import "io"

// Lock is an exclusive lock on a file. Close releases it.
type Lock struct {
	d    *FS
	c    io.Closer
	name string
}

// Lock takes the exclusive lock on the file at name, and makes the file when
// it does not exist. It fails when another lock holds the file, also when
// that lock is in the same process.
//
// Lock can make a file, so it is an operation that changes the disk: a
// failure has the mark diskerr.ErrWriteFailed and breaks the FS, and a broken
// FS refuses it with the first error.
func (d *FS) Lock(name string) (*Lock, error) {
	var c io.Closer
	err := d.runWrite(func() error {
		var lerr error
		c, lerr = d.fs.Lock(name)
		return lerr
	}, func() string { return "lock the file " + name })
	if err != nil {
		return nil, err
	}
	return &Lock{d: d, c: c, name: name}, nil
}

// Close releases the lock. A failure has the mark diskerr.ErrWriteFailed and
// breaks the FS. After the FS broke, Close still releases the lock, so that
// the lock does not stay, and returns the first error.
func (l *Lock) Close() error {
	err := l.c.Close()
	if first := l.d.Err(); first != nil {
		return first
	}
	if err != nil {
		return l.d.writeFailed("release the lock of the file "+l.name, err)
	}
	return nil
}
