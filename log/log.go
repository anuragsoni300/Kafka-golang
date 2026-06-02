// Package log is the heart of our mini-Kafka: an append-only commit log.
//
// WHY THIS EXISTS:
// Kafka is, at its core, a "distributed commit log". A commit log is a data
// structure with only two operations:
//
//  1. Append a record to the end.
//  2. Read records starting at some position (called an "offset").
//
// You cannot modify or delete individual records in the middle. This sounds
// restrictive, but it's exactly what makes Kafka fast, durable, and easy to
// replicate: writes are sequential (great for disks), and readers can replay
// history just by remembering where they left off.
//
// In this file we build the simplest possible version: an in-memory log.
// In later steps we'll move it to disk, add an index, split it into segments,
// and finally expose it over the network.
package log

import (
	"errors"
	"sync"
)

// ErrOffsetOutOfRange is returned when a consumer asks to read at an offset
// that does not (yet) exist. Real Kafka returns the same error code
// (OFFSET_OUT_OF_RANGE) when, for example, a consumer's saved offset has been
// deleted by retention, or it's asking for a record that hasn't been produced.
var ErrOffsetOutOfRange = errors.New("offset out of range")

// Record is a single entry in the log.
//
// WHY a struct (and not just []byte)?
// In Kafka every record has:
//   - a payload (Value),
//   - an Offset assigned by the broker when it's appended (NOT by the client),
//   - later: a key, a timestamp, headers, etc.
//
// Assigning the offset on the server side is critical: it's how Kafka
// guarantees a total order of records within a partition.
type Record struct {
	Offset uint64 // position of this record in the log (0, 1, 2, ...)
	Value  []byte // the actual payload bytes
}

// Log is our append-only commit log.
//
// WHY a slice?
// A slice gives us O(1) append and O(1) indexed reads, which exactly matches
// the two operations a commit log needs. The slice index doubles as the
// offset, which keeps Step 1 dead simple.
//
// WHY a mutex?
// Kafka brokers serve many producers and consumers concurrently. Even in this
// toy version we want Append and Read to be safe to call from multiple
// goroutines. We use a sync.RWMutex because reads vastly outnumber writes in
// typical workloads, and RWMutex lets many readers proceed in parallel.
type Log struct {
	mu      sync.RWMutex
	records []Record
}

// New constructs an empty Log.
//
// WHY a constructor instead of using the zero value?
// Right now the zero value would actually work fine. But once we add files,
// indexes, and configuration (segment size, directory path, ...) a constructor
// becomes the natural place to validate inputs and open resources. Establishing
// the pattern early keeps the API stable as we grow.
func New() *Log {
	return &Log{
		records: make([]Record, 0),
	}
}

// Append adds a new record to the end of the log and returns the offset it
// was assigned.
//
// WHY return the offset?
// Producers need to know "where did my record land?" so they can, for example,
// log it, return it to a caller, or wait for replicas to catch up to it.
// In Kafka this is exactly what a ProduceResponse contains.
//
// WHY assign the offset here (instead of letting the caller pick)?
// The log is the single source of truth for ordering. If callers picked their
// own offsets, two concurrent producers could collide. By assigning offsets
// under the lock, we guarantee a strict, gap-free, monotonically increasing
// sequence — the cornerstone of Kafka's ordering guarantee within a partition.
func (l *Log) Append(value []byte) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()

	offset := uint64(len(l.records))
	l.records = append(l.records, Record{
		Offset: offset,
		Value:  value,
	})
	return offset
}

// Read returns the record at the given offset.
//
// WHY read by offset (and not by "next unread")?
// This is one of Kafka's most important design choices. The *consumer* tracks
// its position, not the broker. The broker just answers "give me what's at
// offset N". This makes the broker stateless with respect to consumers, which
// is what lets Kafka scale to thousands of consumers cheaply, and lets
// consumers rewind/replay simply by asking for an older offset.
func (l *Log) Read(offset uint64) (Record, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if offset >= uint64(len(l.records)) {
		return Record{}, ErrOffsetOutOfRange
	}
	return l.records[offset], nil
}

// ReadFrom returns up to maxRecords records starting at the given offset.
// This is the foundation of Kafka's Fetch API.
//
// WHY a batch read (instead of calling Read in a loop)?
//  1. Network efficiency. In real Kafka every Read would be a round-trip
//     over TCP. Returning N records in one call amortizes that cost across
//     N records: one request header, one response header, one syscall on
//     each side. Throughput jumps by orders of magnitude.
//  2. Disk efficiency. Once the log lives on disk (Step 3), a batch read
//     becomes a single sequential read of a contiguous file region — the
//     fastest thing a disk can do. It also unlocks the famous "zero-copy"
//     trick: the kernel can splice bytes straight from the file into the
//     socket via sendfile(2), never copying them into user space at all.
//  3. Producer batches stay intact. Producers also send records in batches.
//     If consumers fetched one-by-one, we'd be tearing those batches apart
//     for no reason.
//
// WHY pull (consumer calls us) instead of push (we call consumer)?
//   - Backpressure is automatic: a slow consumer just polls less often.
//     A push broker would have to buffer (and eventually drop or block).
//   - The consumer chooses its own pace, batch size, and starting offset —
//     including rewinding to replay old data.
//   - The broker stays stateless w.r.t. consumers, which is why one broker
//     can cheaply serve thousands of them.
//
// WHY maxRecords (instead of returning everything from offset to the end)?
// A real fetch is bounded by a byte budget (e.g. fetch.max.bytes) so a
// single request can't OOM the broker or the consumer. maxRecords is the
// count-based analogue we'll use until Step 3 introduces real byte sizes.
//
// WHY no error when offset == Len() (i.e. "caught up")?
// A consumer that has read everything will repeatedly ask for the next
// offset. That's not an error — it just means "nothing new yet, try again
// later." We return an empty slice. Only offsets *beyond* the end are
// genuinely out of range. (Real Kafka draws the same line: asking for the
// log-end-offset is fine and returns empty; asking past it is an error.)
func (l *Log) ReadFrom(offset uint64, maxRecords int) ([]Record, error) {
	if maxRecords <= 0 {
		return nil, nil
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	end := uint64(len(l.records))
	if offset == end {
		return nil, nil // caught up, not an error
	}
	if offset > end {
		return nil, ErrOffsetOutOfRange
	}

	stop := offset + uint64(maxRecords)
	if stop > end {
		stop = end
	}

	// WHY copy the slice AND each Value (instead of returning l.records[offset:stop])?
	// Returning the underlying slice would expose our internal storage —
	// the caller could mutate Record.Value bytes, or hold a reference that
	// prevents GC, or (worst of all) see torn data if a future version of
	// Append reallocates the backing array.
	//
	// Note: a plain `copy` of []Record is shallow — it duplicates the Record
	// structs, but each Record's Value field is a []byte header that still
	// points at our internal bytes. So we also copy each Value. Yes, it costs
	// allocations; correctness first, we'll optimize when we go zero-copy in
	// Step 4.
	out := make([]Record, stop-offset)
	for i, rec := range l.records[offset:stop] {
		valCopy := make([]byte, len(rec.Value))
		copy(valCopy, rec.Value)
		out[i] = Record{Offset: rec.Offset, Value: valCopy}
	}
	return out, nil
}

// Len returns the number of records in the log.
//
// WHY expose this?
// It's useful for tests and for a consumer to ask "how far behind am I?".
// In Kafka this concept is called the "log end offset" (LEO).
func (l *Log) Len() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return uint64(len(l.records))
}
