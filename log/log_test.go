package log

import (
	"bytes"
	"sync"
	"testing"
)

// TestAppendAssignsSequentialOffsets verifies the most fundamental promise
// of a commit log: offsets start at 0 and increase by 1 with every append,
// with no gaps. Real Kafka makes the same guarantee within a partition.
func TestAppendAssignsSequentialOffsets(t *testing.T) {
	l := New()

	for i := 0; i < 5; i++ {
		got := l.Append([]byte("hello"))
		want := uint64(i)
		if got != want {
			t.Fatalf("append #%d: got offset %d, want %d", i, got, want)
		}
	}

	if l.Len() != 5 {
		t.Fatalf("Len: got %d, want 5", l.Len())
	}
}

// TestReadReturnsWhatWasAppended verifies the second promise: whatever bytes
// you wrote come back unchanged when read by offset.
func TestReadReturnsWhatWasAppended(t *testing.T) {
	l := New()
	values := [][]byte{
		[]byte("first"),
		[]byte("second"),
		[]byte("third"),
	}
	for _, v := range values {
		l.Append(v)
	}

	for i, want := range values {
		rec, err := l.Read(uint64(i))
		if err != nil {
			t.Fatalf("read offset %d: %v", i, err)
		}
		if rec.Offset != uint64(i) {
			t.Errorf("offset: got %d, want %d", rec.Offset, i)
		}
		if !bytes.Equal(rec.Value, want) {
			t.Errorf("value at %d: got %q, want %q", i, rec.Value, want)
		}
	}
}

// TestReadOutOfRange documents what happens when a consumer asks for a record
// that doesn't exist yet. Kafka returns OFFSET_OUT_OF_RANGE; we return our
// equivalent sentinel error.
func TestReadOutOfRange(t *testing.T) {
	l := New()
	l.Append([]byte("only one"))

	if _, err := l.Read(1); err != ErrOffsetOutOfRange {
		t.Fatalf("got %v, want ErrOffsetOutOfRange", err)
	}
}

// TestConcurrentAppends proves the mutex actually serializes writers: with
// N goroutines each appending once, we must end up with exactly N records
// and offsets 0..N-1 with no duplicates and no gaps.
func TestConcurrentAppends(t *testing.T) {
	l := New()
	const n = 1000

	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			l.Append([]byte("x"))
		}()
	}
	wg.Wait()

	if l.Len() != n {
		t.Fatalf("Len: got %d, want %d", l.Len(), n)
	}

	seen := make(map[uint64]bool, n)
	for i := uint64(0); i < n; i++ {
		rec, err := l.Read(i)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if seen[rec.Offset] {
			t.Fatalf("duplicate offset %d", rec.Offset)
		}
		seen[rec.Offset] = true
	}
}
