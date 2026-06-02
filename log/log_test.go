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

	for i := range 5 {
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

// TestReadFromReturnsBatch verifies the core Fetch behavior: ask at offset N
// for up to K records and get back the next K (or fewer, if fewer exist).
func TestReadFromReturnsBatch(t *testing.T) {
	l := New()
	for i := 0; i < 10; i++ {
		l.Append([]byte{byte(i)})
	}

	batch, err := l.ReadFrom(3, 4)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(batch) != 4 {
		t.Fatalf("len: got %d, want 4", len(batch))
	}
	for i, rec := range batch {
		wantOffset := uint64(3 + i)
		if rec.Offset != wantOffset {
			t.Errorf("batch[%d].Offset: got %d, want %d", i, rec.Offset, wantOffset)
		}
		if !bytes.Equal(rec.Value, []byte{byte(3 + i)}) {
			t.Errorf("batch[%d].Value: got %v", i, rec.Value)
		}
	}
}

// TestReadFromTruncatesAtEnd documents what happens when you ask for more
// than exists: you get whatever is available, no error. This is exactly how
// real Kafka consumers behave — "give me up to 500 records" returns 12 if
// only 12 are available.
func TestReadFromTruncatesAtEnd(t *testing.T) {
	l := New()
	for i := 0; i < 5; i++ {
		l.Append([]byte("x"))
	}

	batch, err := l.ReadFrom(3, 100)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(batch) != 2 { // offsets 3, 4
		t.Fatalf("len: got %d, want 2", len(batch))
	}
}

// TestReadFromAtEndIsEmptyNotError encodes the "caught up" rule: asking at
// the log-end-offset is normal and returns an empty batch. A polling consumer
// hits this constantly.
func TestReadFromAtEndIsEmptyNotError(t *testing.T) {
	l := New()
	l.Append([]byte("a"))
	l.Append([]byte("b"))

	batch, err := l.ReadFrom(l.Len(), 10)
	if err != nil {
		t.Fatalf("caught-up read should not error, got %v", err)
	}
	if len(batch) != 0 {
		t.Fatalf("caught-up read should be empty, got %d records", len(batch))
	}
}

// TestReadFromPastEndIsError: asking strictly beyond the end is genuinely
// wrong (the consumer lost its place, or retention deleted what it wanted).
func TestReadFromPastEndIsError(t *testing.T) {
	l := New()
	l.Append([]byte("a"))

	if _, err := l.ReadFrom(5, 10); err != ErrOffsetOutOfRange {
		t.Fatalf("got %v, want ErrOffsetOutOfRange", err)
	}
}

// TestReadFromReturnsACopy proves we don't leak our internal slice: mutating
// the returned batch must not affect a later read.
func TestReadFromReturnsACopy(t *testing.T) {
	l := New()
	l.Append([]byte{1, 2, 3})

	batch, _ := l.ReadFrom(0, 1)
	batch[0].Value[0] = 99 // try to corrupt internal state

	rec, _ := l.Read(0)
	if rec.Value[0] == 99 {
		t.Fatal("ReadFrom leaked a reference to internal storage; mutation bled through")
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
