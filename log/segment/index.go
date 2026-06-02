// index.go — sidecar index for a segment file.
//
// WHY AN INDEX?
// Without one, finding offset N in a segment means scanning the .log file
// from byte 0, parsing every length prefix until we've counted N records.
// That's O(n) per read. Unacceptable.
//
// The index maps "offset → byte position in the .log file" so we can jump
// straight there. With a fixed-size entry format, binary search is trivial
// because the Nth entry is always at byte N * entrySize.
//
// ON-DISK FORMAT (one entry per record for now; we'll discuss sparse below):
//
//	┌──────────────┬──────────────┐
//	│ relOffset    │  position    │
//	│   (4 B BE)   │   (4 B BE)   │
//	└──────────────┴──────────────┘
//
// "relOffset" is the offset MINUS the segment's baseOffset. Why relative?
// Because a uint32 can only hold ~4 billion. Absolute offsets in a long-lived
// topic easily exceed that. Storing them relative to the segment lets each
// segment hold up to 4 billion records before overflowing — plenty, since
// segments roll long before that. Real Kafka uses the same trick.
//
// "position" is also a uint32 — capping segment size at ~4 GiB, which is
// far above any sane segment size (Kafka's default is 1 GiB).
//
// DENSE vs SPARSE:
// We start dense (one index entry per record) for clarity. Real Kafka is
// sparse: one entry per ~4 KB of log. To make this index sparse, change
// the caller's policy — only call Append when bytesSinceLastIndex >= 4096.
// The lookup code below DOES NOT CHANGE: it already does "find the largest
// entry <= target, then scan forward in the .log". With a dense index the
// forward scan is zero records; with sparse it's a few. Same algorithm.
package segment

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// entrySize is the on-disk size of one index entry.
// Fixed size is what makes binary search trivial: entry N starts at byte
// N * entrySize. No parsing, no scanning.
const entrySize = 8 // 4 bytes relOffset + 4 bytes position

// ErrIndexEmpty is returned by Lookup when the index has no entries.
// Callers should treat this as "scan the .log from position 0."
var ErrIndexEmpty = errors.New("index is empty")

// IndexEntry is one (relOffset, position) pair.
//
// WHY a struct (not a tuple/two return values)?
// We pass these around between Lookup callers and the segment's Read path.
// A named struct makes the code self-documenting and lets us add fields
// later (e.g. timestamp, for time-based lookups, which Kafka also supports).
type IndexEntry struct {
	RelOffset uint32
	Position  uint32
}

// Index is the sidecar index for one segment.
//
// WHY hold the file open (instead of opening per lookup)?
// Lookups are hot-path. Opening a file is a syscall (and often a directory
// lookup); doing it per Read would dwarf the actual read cost.
//
// WHY also cache nEntries in memory?
// Binary search needs to know the number of entries. We could stat() the
// file on every lookup, but that's a syscall we can avoid by tracking it
// in memory and updating it on Append.
type Index struct {
	file     *os.File
	nEntries uint32 // number of entries currently in the file
}

func indexFileName(baseOffset uint64) string {
	return fmt.Sprintf("%020d.index", baseOffset)
}

// OpenIndex creates or opens the index file for a segment.
//
// WHY recompute nEntries from the file size instead of trusting a header?
// Same reason Segment.recover scans the .log: a crash mid-write could leave
// a partial entry. We round the file size DOWN to a whole number of entries
// and truncate any trailing garbage. The index is just a cache — even if we
// lose the last few entries, the .log file is authoritative and we can
// rebuild the missing index entries by scanning the .log (see Rebuild
// comment on Segment in Step 4 wiring).
func OpenIndex(dir string, baseOffset uint64) (*Index, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, indexFileName(baseOffset))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}

	stat, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	// Round down to a whole number of entries. Any partial trailing entry
	// (from a crash) is discarded.
	size := stat.Size()
	whole := size - (size % entrySize)
	if whole != size {
		if err := f.Truncate(whole); err != nil {
			_ = f.Close()
			return nil, err
		}
	}

	return &Index{
		file:     f,
		nEntries: uint32(whole / entrySize),
	}, nil
}

// Append writes one (relOffset, position) entry to the end of the index.
//
// WHY write at a computed offset (WriteAt) instead of seeking + writing?
// Same reason Read uses ReadAt: no shared cursor, safe to call concurrently
// with readers, no risk of a misplaced seek leaving the cursor wrong.
func (i *Index) Append(relOffset, position uint32) error {
	var buf [entrySize]byte
	binary.BigEndian.PutUint32(buf[0:4], relOffset)
	binary.BigEndian.PutUint32(buf[4:8], position)

	pos := int64(i.nEntries) * entrySize
	if _, err := i.file.WriteAt(buf[:], pos); err != nil {
		return err
	}
	i.nEntries++
	return nil
}

// Lookup returns the index entry with the LARGEST RelOffset that is still
// <= target. This is the entry-point for reading.
//
// WHY "largest <= target" (instead of exact match)?
// A sparse index doesn't have an entry for every offset. The right answer
// is "the closest indexed offset at or before target" — i.e. the floor.
// The caller then scans forward in the .log file from that position until
// it reaches the exact target. With a dense index this floor IS the target;
// with a sparse index it's a few records before. The algorithm is identical.
//
// WHY binary search?
// Index entries are sorted (we only ever Append, and relOffset is monotonic
// because the segment assigns offsets monotonically). Fixed entry size means
// we can index into the file by entry number. log₂(N) reads instead of N.
//
// WHY read entries one by one (and not mmap the whole file)?
// Simpler. The OS page cache will keep recently-touched entries in RAM, so
// the per-entry ReadAt is effectively a memory access. Real Kafka does mmap
// the index for max throughput; we'll discuss adding that as an optimization
// later, but it's not required for correctness.
func (i *Index) Lookup(targetRelOffset uint32) (IndexEntry, error) {
	if i.nEntries == 0 {
		return IndexEntry{}, ErrIndexEmpty
	}

	// Standard "find the rightmost entry <= target" binary search.
	// Invariant: answer is in [lo, hi).
	lo, hi := uint32(0), i.nEntries
	for lo < hi {
		mid := (lo + hi) / 2
		e, err := i.entryAt(mid)
		if err != nil {
			return IndexEntry{}, err
		}
		if e.RelOffset <= targetRelOffset {
			lo = mid + 1 // mid is a candidate; look right for something bigger but still <=
		} else {
			hi = mid // mid is too big
		}
	}
	// lo is the count of entries with RelOffset <= target. The last such
	// entry sits at index lo-1.
	if lo == 0 {
		// Target is before our very first indexed entry. Caller should scan
		// from the start of the .log file (position 0).
		return IndexEntry{RelOffset: 0, Position: 0}, nil
	}
	return i.entryAt(lo - 1)
}

// entryAt reads the entry at the given entry index (0-based).
func (i *Index) entryAt(n uint32) (IndexEntry, error) {
	var buf [entrySize]byte
	if _, err := i.file.ReadAt(buf[:], int64(n)*entrySize); err != nil {
		return IndexEntry{}, err
	}
	return IndexEntry{
		RelOffset: binary.BigEndian.Uint32(buf[0:4]),
		Position:  binary.BigEndian.Uint32(buf[4:8]),
	}, nil
}

// NumEntries reports how many entries are in the index. Used by tests and
// (later) by the sparse-index policy to decide when to skip an Append.
func (i *Index) NumEntries() uint32 { return i.nEntries }

// Sync flushes the index file to disk. Same trade-off as Segment.Sync:
// we don't sync on every Append (would tank throughput). The index is
// rebuildable from the .log file, so losing the tail of the index on a
// crash is annoying but not catastrophic.
func (i *Index) Sync() error { return i.file.Sync() }

// Close syncs (best-effort) and closes the file.
func (i *Index) Close() error {
	syncErr := i.file.Sync()
	closeErr := i.file.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// suppress "imported and not used" if io ever gets dropped during edits.
var _ = io.EOF
