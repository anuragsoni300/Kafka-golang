// Package segment implements a single on-disk log file: a "segment".
//
// WHY A SEGMENT (instead of one giant log file)?
// Kafka splits a partition's log into many fixed-size files called segments.
// Reasons:
//
//  1. Deletion is cheap. To enforce retention ("keep last 7 days"), Kafka
//     just unlinks whole old segment files. You can't easily delete the
//     first 10 GB from the middle of a 100 GB file; you CAN delete a 1 GB
//     file in one syscall.
//
//  2. Only the newest segment is being written to. All older segments are
//     immutable, which means they can be safely memory-mapped, served via
//     zero-copy sendfile(), or replicated without coordination.
//
//  3. Each segment can have its own index (Step 4), keeping index sizes
//     bounded.
//
// In this step we build ONE segment. Step 5 will manage many segments and
// "roll" to a new one when the current one fills up.
//
// ON-DISK FORMAT (this step):
//
//	┌──────────────┬──────────────────────┐
//	│ length (4 B, │  value (length bytes)│
//	│  big-endian) │                      │
//	└──────────────┴──────────────────────┘
//
// Records are written back-to-back. There is no per-record offset stored on
// disk: the Nth record in the file has offset baseOffset + N. That's a tiny
// design choice with big consequences — it means we never have to update
// stored offsets, and reading by file position is enough to know the offset.
//
// WHY big-endian?
// Network byte order. Every real-world wire format (Kafka's included) uses
// big-endian for portability. Doing it now means the on-disk format and the
// future wire format will already match — no conversions needed.
package segment

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// lenPrefixBytes is the size of the length field that frames every record.
// 4 bytes (uint32) caps a single record at ~4 GiB, which is far more than
// any sane message size. Kafka uses a varint here to save bytes on small
// records; we'll stick with a fixed 4 bytes for clarity.
const lenPrefixBytes = 4

// ErrOffsetOutOfRange mirrors the error from the in-memory log.
// Kept package-local so callers can switch implementations without import
// gymnastics. (Step 5 will introduce a shared errors package.)
var ErrOffsetOutOfRange = errors.New("offset out of range")

// Record is the on-disk equivalent of log.Record. Duplicated for now to keep
// the segment package self-contained. We'll unify the types in Step 5.
type Record struct {
	Offset uint64
	Value  []byte
}

// Segment is one append-only file on disk.
//
// WHY store baseOffset?
// The file is named after baseOffset (e.g. "00000000000000000000.log") so we
// can find it again after a restart. baseOffset is also needed to translate
// "the Nth record in this file" into a global offset.
//
// WHY track nextOffset and size in memory?
// Both are derivable from the file (count records / stat the file), but
// caching them avoids a syscall on every Append. We'll recompute them on
// Open by scanning the file once.
type Segment struct {
	file       *os.File
	baseOffset uint64 // offset of the first record stored in this file
	nextOffset uint64 // offset the NEXT Append will receive
	size       int64  // current file size in bytes
}

// segmentFileName builds the conventional name for a segment file.
// Kafka uses 20-digit zero-padded base offsets so files sort lexicographically
// in the same order as numerically. We do the same.
func segmentFileName(baseOffset uint64) string {
	return fmt.Sprintf("%020d.log", baseOffset)
}

// Open creates or opens a segment file in dir with the given baseOffset.
//
// WHY O_APPEND | O_CREATE?
//   - O_APPEND guarantees writes go to the end of the file ATOMICALLY at the
//     OS level, even with multiple writers. We still hold our own lock in
//     higher layers, but O_APPEND is cheap insurance against accidental
//     seek-then-write bugs.
//   - O_CREATE means "make the file if it doesn't exist." On a fresh broker
//     start, the first segment doesn't exist yet.
//
// WHY 0644 perms?
// Standard "owner can write, everyone can read" for service data files.
// Matches Kafka's defaults.
//
// WHY scan the file on open?
// To recover nextOffset and size after a restart. The file on disk is the
// source of truth; the in-memory counters must be reconstructed from it.
// This is a microcosm of how a real broker recovers state at startup.
func Open(dir string, baseOffset uint64) (*Segment, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("mkdir %s: %w", dir, err)
	}

	path := filepath.Join(dir, segmentFileName(baseOffset))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}

	s := &Segment{
		file:       f,
		baseOffset: baseOffset,
		nextOffset: baseOffset,
	}

	// Recover counters by scanning the file from the start.
	if err := s.recover(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("recover %s: %w", path, err)
	}
	return s, nil
}

// recover walks the file from byte 0 to the end, counting records and
// computing the on-disk size. It is called once at Open.
//
// WHY scan instead of trusting a stored "record count"?
// Crashes happen. If we wrote the length prefix but died before writing the
// payload (or vice versa), the file is corrupt at the tail. By scanning, we
// learn exactly where valid data ends and we can truncate the trailing
// garbage. This is the simplest form of "log recovery" — and it's exactly
// what real Kafka does at broker startup.
func (s *Segment) recover() error {
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	var pos int64
	var lenBuf [lenPrefixBytes]byte
	for {
		n, err := io.ReadFull(s.file, lenBuf[:])
		if err == io.EOF {
			break // clean end of file
		}
		if err == io.ErrUnexpectedEOF {
			// We got a partial length prefix. Truncate to the last known-good
			// position and stop. The trailing partial bytes are unrecoverable.
			return s.truncateTo(pos)
		}
		if err != nil {
			return err
		}

		recLen := binary.BigEndian.Uint32(lenBuf[:])
		// Skip the payload bytes by seeking; faster than reading them into a buffer.
		newPos, err := s.file.Seek(int64(recLen), io.SeekCurrent)
		if err != nil {
			return err
		}

		// Check we actually have that many bytes; the seek may have gone past EOF.
		stat, err := s.file.Stat()
		if err != nil {
			return err
		}
		if newPos > stat.Size() {
			// Partial payload after a valid length prefix. Truncate and stop.
			return s.truncateTo(pos)
		}

		pos = newPos
		_ = n
		s.nextOffset++
	}

	s.size = pos
	// Position the file at the end so future appends go to the right place.
	_, err := s.file.Seek(0, io.SeekEnd)
	return err
}

func (s *Segment) truncateTo(pos int64) error {
	if err := s.file.Truncate(pos); err != nil {
		return err
	}
	s.size = pos
	if _, err := s.file.Seek(pos, io.SeekStart); err != nil {
		return err
	}
	return nil
}

// Append writes one record to the end of the segment and returns the offset
// it was assigned.
//
// WHY write length prefix and payload in ONE Write call?
// To avoid the "torn write" problem: if we issued two separate writes and
// crashed between them, the file would contain a length prefix with no
// payload. By concatenating them into one buffer and one write call, the
// kernel writes both atomically with respect to other readers (though NOT
// with respect to power loss — that's what fsync is for; see Sync below).
//
// WHY NOT fsync here?
// Calling fsync on every Append would cap throughput at the disk's IOPS
// (~hundreds to a few thousand per second on consumer SSDs). Kafka instead
// writes to the OS page cache and relies on replication for durability:
// if one broker dies before the page cache is flushed, another replica
// already has the data. We expose Sync() separately so callers can choose
// their durability story — this mirrors Kafka's acks=1 vs acks=all knob.
func (s *Segment) Append(value []byte) (uint64, error) {
	buf := make([]byte, lenPrefixBytes+len(value))
	binary.BigEndian.PutUint32(buf[:lenPrefixBytes], uint32(len(value)))
	copy(buf[lenPrefixBytes:], value)

	n, err := s.file.Write(buf)
	if err != nil {
		return 0, err
	}
	if n != len(buf) {
		return 0, io.ErrShortWrite
	}

	offset := s.nextOffset
	s.nextOffset++
	s.size += int64(n)
	return offset, nil
}

// Sync forces the OS to flush this segment's page cache to the physical disk.
//
// WHY a separate method?
// Durability vs throughput is a knob, not a constant. Callers (or the future
// broker config) decide:
//   - No Sync: fastest, durability relies on replication.
//   - Sync periodically: bounded data loss window.
//   - Sync on every Append: maximum single-node durability, lowest throughput.
//
// In Kafka this is the log.flush.* family of settings, and the per-produce
// acks setting (acks=all only acknowledges once all in-sync replicas have
// the record in their page cache; it doesn't actually require fsync).
func (s *Segment) Sync() error {
	return s.file.Sync()
}

// Read returns the record at the given absolute offset.
//
// WHY scan from the start?
// Without an index, we have no way to map "offset 42" to a byte position in
// the file. We must replay framing from byte 0, counting records until we
// reach the one we want. This is O(n) per read — clearly unacceptable for
// production, which is why Step 4 introduces an index file that makes this
// O(log n) (or effectively O(1) given Kafka's sparse indexing).
//
// WHY allowed at all then? Two reasons:
//  1. Step-by-step learning: feel the pain that the index solves.
//  2. Reads of *recent* records (the common case) are still cheap because
//     the OS page cache holds the tail of the file in RAM.
func (s *Segment) Read(offset uint64) (Record, error) {
	if offset < s.baseOffset || offset >= s.nextOffset {
		return Record{}, ErrOffsetOutOfRange
	}
	target := offset - s.baseOffset // Nth record in this file (0-based)

	// Read from a fresh position so concurrent Reads don't fight over the
	// file's seek cursor. ReadAt takes an absolute position and does NOT
	// move the cursor — it's the right tool for random reads on a shared fd.
	var pos int64
	var lenBuf [lenPrefixBytes]byte
	for i := uint64(0); ; i++ {
		if _, err := s.file.ReadAt(lenBuf[:], pos); err != nil {
			return Record{}, err
		}
		recLen := binary.BigEndian.Uint32(lenBuf[:])

		if i == target {
			value := make([]byte, recLen)
			if _, err := s.file.ReadAt(value, pos+lenPrefixBytes); err != nil {
				return Record{}, err
			}
			return Record{Offset: offset, Value: value}, nil
		}

		pos += lenPrefixBytes + int64(recLen)
	}
}

// NextOffset is the offset the next Append will receive. Equivalent to LEO
// (log end offset) for this segment.
func (s *Segment) NextOffset() uint64 { return s.nextOffset }

// BaseOffset is the offset of the first record stored in this segment.
func (s *Segment) BaseOffset() uint64 { return s.baseOffset }

// Size returns the segment's current size in bytes. Used by Step 5 to decide
// when to roll to a new segment.
func (s *Segment) Size() int64 { return s.size }

// Close flushes (best-effort) and closes the underlying file.
//
// WHY Sync before Close?
// Close itself does NOT guarantee data is on disk — it just releases the fd.
// If the process exits cleanly we want the data to be there. For crash
// scenarios this doesn't help (the process is already gone), but for clean
// shutdowns it's the right thing to do.
func (s *Segment) Close() error {
	syncErr := s.file.Sync()
	closeErr := s.file.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
