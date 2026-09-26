package datagen

import (
	"io"
)

// Reader streams an object's worth of generated content without ever
// holding the object in memory. It is seekable so a multipart part can
// start at its own offset, and rewindable so a retry can resend.
type Reader struct {
	g    *Generator
	off  int64 // where this reader starts in the object
	size int64
	pos  int64
}

// NewReader returns a reader over size bytes of g's stream.
func NewReader(g *Generator, size int64) *Reader { return &Reader{g: g, size: size} }

func (r *Reader) Read(p []byte) (int, error) {
	if r.pos >= r.size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if left := r.size - r.pos; n > left {
		n = left
	}
	// Fill rather than Source: several parts of one multipart upload read
	// from the same generator at the same time.
	r.g.Fill(p[:n], r.off+r.pos)
	r.pos += n
	return int(n), nil
}

func (r *Reader) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		r.pos = off
	case io.SeekCurrent:
		r.pos += off
	case io.SeekEnd:
		r.pos = r.size + off
	}
	if r.pos < 0 {
		r.pos = 0
	}
	return r.pos, nil
}

func (r *Reader) Close() error { return nil }

// Size is how many bytes the reader will produce from the start.
func (r *Reader) Size() int64 { return r.size }
