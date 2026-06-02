// Package log is the heart of our mini-Kafka: an append-only commit log.
//
// WHY THIS EXISTS:
// Kafka is, at its core, a "distributed commit log". A commit log is a data
// structure with only two operations:
//
//   1. Append a record to the end.
//   2. Read records starting at some position (called an "offset").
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
