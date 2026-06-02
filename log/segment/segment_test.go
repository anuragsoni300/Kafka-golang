package segment

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// TestAppendAndReadRoundTrip is the on-disk equivalent of our in-memory log
// test: write some records, read them back, verify offsets and bytes.
func TestAppendAndReadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	values := [][]byte{
		[]byte("alpha"),
		[]byte("bravo"),
		[]byte("charlie"),
	}
	for i, v := range values {
		off, err := s.Append(v)
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		if off != uint64(i) {
			t.Errorf("offset: got %d, want %d", off, i)
		}
	}

	for i, want := range values {
		rec, err := s.Read(uint64(i))
		if err != nil {
			t.Fatalf("Read %d: %v", i, err)
		}
		if !bytes.Equal(rec.Value, want) {
			t.Errorf("Read %d: got %q, want %q", i, rec.Value, want)
		}
	}
}

// TestPersistenceAcrossReopen is the whole point of going to disk: close
// the segment (simulating a clean broker shutdown), open it again, and the
// data must still be there with correct offsets.
func TestPersistenceAcrossReopen(t *testing.T) {
	dir := t.TempDir()

	s, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open #1: %v", err)
	}
	for _, v := range [][]byte{[]byte("one"), []byte("two"), []byte("three")} {
		if _, err := s.Append(v); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and check.
	s2, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open #2: %v", err)
	}
	defer s2.Close()

	if s2.NextOffset() != 3 {
		t.Errorf("NextOffset after reopen: got %d, want 3", s2.NextOffset())
	}

	rec, err := s2.Read(1)
	if err != nil {
		t.Fatalf("Read 1: %v", err)
	}
	if !bytes.Equal(rec.Value, []byte("two")) {
		t.Errorf("Read 1: got %q, want %q", rec.Value, "two")
	}

	// New appends pick up the right offset.
	off, err := s2.Append([]byte("four"))
	if err != nil {
		t.Fatalf("Append after reopen: %v", err)
	}
	if off != 3 {
		t.Errorf("offset after reopen: got %d, want 3", off)
	}
}

// TestRecoveryFromPartialWrite simulates a crash mid-write: the length prefix
// is on disk but the payload is incomplete. Open() must truncate the garbage
// and recover cleanly. This is the simplest form of "log recovery" that real
// Kafka performs on startup.
func TestRecoveryFromPartialWrite(t *testing.T) {
	dir := t.TempDir()

	// First, write one valid record so we have a known-good prefix.
	s, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := s.Append([]byte("good")); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Now corrupt the file by appending a length prefix that promises 100 bytes
	// but providing only 3. This mimics a crash between length and payload.
	path := filepath.Join(dir, "00000000000000000000.log")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open for corruption: %v", err)
	}
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], 100)
	if _, err := f.Write(lenBuf[:]); err != nil {
		t.Fatalf("write bad length: %v", err)
	}
	if _, err := f.Write([]byte{0xAA, 0xBB, 0xCC}); err != nil {
		t.Fatalf("write partial payload: %v", err)
	}
	f.Close()

	// Reopen — recovery should truncate the garbage and leave the good record.
	s2, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open after corruption: %v", err)
	}
	defer s2.Close()

	if s2.NextOffset() != 1 {
		t.Errorf("NextOffset: got %d, want 1 (the good record only)", s2.NextOffset())
	}

	rec, err := s2.Read(0)
	if err != nil {
		t.Fatalf("Read 0: %v", err)
	}
	if !bytes.Equal(rec.Value, []byte("good")) {
		t.Errorf("Read 0: got %q, want %q", rec.Value, "good")
	}

	// And we can keep appending normally.
	if _, err := s2.Append([]byte("after-recovery")); err != nil {
		t.Fatalf("Append after recovery: %v", err)
	}
}

// TestReadOutOfRangeBothSides: below baseOffset and at/above nextOffset must
// both return ErrOffsetOutOfRange.
func TestReadOutOfRangeBothSides(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 100) // baseOffset deliberately != 0
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	if _, err := s.Append([]byte("x")); err != nil {
		t.Fatalf("Append: %v", err)
	}
	// nextOffset is now 101. Valid read: offset 100.

	if _, err := s.Read(99); err != ErrOffsetOutOfRange {
		t.Errorf("Read(99): got %v, want ErrOffsetOutOfRange", err)
	}
	if _, err := s.Read(101); err != ErrOffsetOutOfRange {
		t.Errorf("Read(101): got %v, want ErrOffsetOutOfRange", err)
	}
	rec, err := s.Read(100)
	if err != nil {
		t.Fatalf("Read(100): %v", err)
	}
	if rec.Offset != 100 {
		t.Errorf("rec.Offset: got %d, want 100", rec.Offset)
	}
}

// TestBaseOffsetIsUsedInFileName documents the naming convention: the file is
// named after its base offset, zero-padded to 20 digits (matches real Kafka).
func TestBaseOffsetIsUsedInFileName(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 42)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	want := "00000000000000000042.log"
	if _, err := os.Stat(filepath.Join(dir, want)); err != nil {
		t.Errorf("expected file %s, stat err: %v", want, err)
	}
}
