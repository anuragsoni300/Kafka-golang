package segment

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestIndexFileIsCreated checks that opening a segment also creates the
// sidecar .index file with the matching base offset.
func TestIndexFileIsCreated(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 7)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	if _, err := os.Stat(filepath.Join(dir, "00000000000000000007.index")); err != nil {
		t.Errorf("expected .index file: %v", err)
	}
}

// TestIndexGrowsWithAppends verifies that (in our dense-index policy) one
// index entry is written per record.
func TestIndexGrowsWithAppends(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	for i := 0; i < 10; i++ {
		if _, err := s.Append([]byte("r")); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}

	if got := s.index.NumEntries(); got != 10 {
		t.Errorf("NumEntries: got %d, want 10", got)
	}
}

// TestReadRandomAccessUsesIndex writes many records of varying sizes (so the
// byte positions are non-trivial) and then reads them in a random-looking
// order. If the index is wrong, payloads come back wrong or reads fail.
func TestReadRandomAccessUsesIndex(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 1000) // non-zero base offset to catch off-by-ones
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	const N = 100
	want := make([][]byte, N)
	for i := 0; i < N; i++ {
		// Variable-length payloads — byte position of record i is NOT i*k.
		v := []byte(fmt.Sprintf("rec-%d-%s", i, bytes.Repeat([]byte("x"), i%17)))
		want[i] = v
		off, err := s.Append(v)
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if off != uint64(1000+i) {
			t.Fatalf("offset: got %d, want %d", off, 1000+i)
		}
	}

	// Read out of order (and the last one first — exercises the index lookup
	// for an arbitrary offset, not just the first/last).
	order := []int{99, 0, 50, 17, 83, 1, 42, 98}
	for _, i := range order {
		rec, err := s.Read(uint64(1000 + i))
		if err != nil {
			t.Fatalf("Read %d: %v", 1000+i, err)
		}
		if !bytes.Equal(rec.Value, want[i]) {
			t.Errorf("Read %d: got %q, want %q", 1000+i, rec.Value, want[i])
		}
	}
}

// TestIndexRebuildAfterDelete: nuke the .index file, reopen, and the segment
// must rebuild it from the .log and serve reads correctly. This proves the
// .log is the source of truth and the index is just a regenerable cache —
// exactly the invariant real Kafka relies on at startup.
func TestIndexRebuildAfterDelete(t *testing.T) {
	dir := t.TempDir()

	s, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := s.Append([]byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Delete the index file. The .log remains intact.
	indexPath := filepath.Join(dir, "00000000000000000000.index")
	if err := os.Remove(indexPath); err != nil {
		t.Fatalf("remove index: %v", err)
	}

	// Reopen: recovery must rebuild the index from scratch.
	s2, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open after index delete: %v", err)
	}
	defer s2.Close()

	if got := s2.index.NumEntries(); got != 5 {
		t.Errorf("rebuilt NumEntries: got %d, want 5", got)
	}

	for i := 0; i < 5; i++ {
		rec, err := s2.Read(uint64(i))
		if err != nil {
			t.Fatalf("Read %d after rebuild: %v", i, err)
		}
		want := []byte(fmt.Sprintf("v%d", i))
		if !bytes.Equal(rec.Value, want) {
			t.Errorf("Read %d: got %q, want %q", i, rec.Value, want)
		}
	}
}

// TestIndexRebuildAfterPartialIndex: simulate a crash where the .log has 5
// records but the index only has the first 3. Recovery must add the missing
// last 2 entries without duplicating the first 3.
func TestIndexRebuildAfterPartialIndex(t *testing.T) {
	dir := t.TempDir()

	s, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := s.Append([]byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Truncate the .index file to only the first 3 entries (3 * 8 = 24 bytes).
	indexPath := filepath.Join(dir, "00000000000000000000.index")
	if err := os.Truncate(indexPath, 3*entrySize); err != nil {
		t.Fatalf("truncate index: %v", err)
	}

	s2, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open after partial index: %v", err)
	}
	defer s2.Close()

	if got := s2.index.NumEntries(); got != 5 {
		t.Errorf("NumEntries after rebuild of partial index: got %d, want 5", got)
	}

	// Critically: the LAST two records must still be readable and correct
	// (they're the ones whose index entries were just rebuilt).
	for _, i := range []int{3, 4} {
		rec, err := s2.Read(uint64(i))
		if err != nil {
			t.Fatalf("Read %d: %v", i, err)
		}
		want := []byte(fmt.Sprintf("v%d", i))
		if !bytes.Equal(rec.Value, want) {
			t.Errorf("Read %d: got %q, want %q", i, rec.Value, want)
		}
	}
}

// TestIndexLookupFloor directly exercises the "largest entry <= target"
// semantics that make the index work for sparse indexing later.
func TestIndexLookupFloor(t *testing.T) {
	dir := t.TempDir()
	idx, err := OpenIndex(dir, 0)
	if err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	defer idx.Close()

	// Simulate a sparse index with entries only at relOffsets 0, 10, 20, 30.
	for _, off := range []uint32{0, 10, 20, 30} {
		if err := idx.Append(off, off*100); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}

	cases := []struct {
		target  uint32
		wantOff uint32
		wantPos uint32
	}{
		{0, 0, 0},      // exact
		{5, 0, 0},      // between 0 and 10 → floor is 0
		{10, 10, 1000}, // exact
		{15, 10, 1000}, // between 10 and 20 → floor is 10
		{29, 20, 2000},
		{30, 30, 3000}, // exact
		{99, 30, 3000}, // past the end → floor is 30
	}
	for _, c := range cases {
		got, err := idx.Lookup(c.target)
		if err != nil {
			t.Fatalf("Lookup(%d): %v", c.target, err)
		}
		if got.RelOffset != c.wantOff || got.Position != c.wantPos {
			t.Errorf("Lookup(%d): got (%d,%d), want (%d,%d)",
				c.target, got.RelOffset, got.Position, c.wantOff, c.wantPos)
		}
	}
}
