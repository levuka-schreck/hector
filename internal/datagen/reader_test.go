package datagen

import (
	"bytes"
	"io"
	"testing"
)

// Content must not depend on how it was read: a single Read, many small
// Reads and a seek to the middle must all agree, or a retried upload would
// send different bytes from the first attempt.
func TestReaderIsStableAcrossReadShapes(t *testing.T) {
	g, err := New(Spec{Kind: Random}, 1<<20, 1<<20, 7, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	const size = 300 << 10

	whole, err := io.ReadAll(NewReader(g, size))
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(whole)) != size {
		t.Fatalf("read %d bytes, want %d", len(whole), size)
	}

	var small bytes.Buffer
	r := NewReader(g, size)
	buf := make([]byte, 7000) // deliberately not a round number
	for {
		n, err := r.Read(buf)
		small.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(whole, small.Bytes()) {
		t.Error("content changed with the read size")
	}

	mid := NewReader(g, size)
	if _, err := mid.Seek(size/2, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	rest, err := io.ReadAll(mid)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rest, whole[size/2:]) {
		t.Error("seeking to the middle gave different bytes from reading through")
	}

	// A rewind must reproduce the first attempt exactly.
	again := NewReader(g, size)
	got, _ := io.ReadAll(again)
	if !bytes.Equal(got, whole) {
		t.Error("a second reader produced different content")
	}
}

// Two workers must never upload identical bytes, or a deduplicating
// endpoint serves the whole profile from one copy.
func TestStreamsDifferBetweenWorkers(t *testing.T) {
	a, _ := New(Spec{Kind: Random}, 1<<20, 1<<20, 7, 1)
	b, _ := New(Spec{Kind: Random}, 1<<20, 1<<20, 7, 2)
	defer a.Close()
	defer b.Close()
	x, _ := io.ReadAll(NewReader(a, 256<<10))
	y, _ := io.ReadAll(NewReader(b, 256<<10))
	if bytes.Equal(x, y) {
		t.Error("two workers generated identical content")
	}
}

func TestPatternsParse(t *testing.T) {
	for _, s := range []string{"", "random", "zero", "compress:40", "dedupe:60"} {
		if _, err := ParseSpec(s); err != nil {
			t.Errorf("ParseSpec(%q): %v", s, err)
		}
	}
	for _, s := range []string{"iozone", "classic", "nonsense", "compress:900"} {
		if _, err := ParseSpec(s); err == nil {
			t.Errorf("ParseSpec(%q) should fail", s)
		}
	}
}
