# Changelog

All notable changes to this project will be documented here.
Each entry links the commit hash to the Kafka concept being learned.

The format is loosely based on [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

_(Things in progress will appear here before they are committed.)_

## Step 4 — Index file (O(log n) reads, rebuildable cache)

**Commit:** [`d55ebd7`](https://github.com/anuragsoni300/Kafka-golang/commit/d55ebd7)

### Added
- `log/segment/index.go` — sidecar `<baseOffset>.index` with fixed-size 8-byte entries: `(relOffset uint32, position uint32)` big-endian.
  - `OpenIndex` truncates any trailing partial entry at startup.
  - `Append(relOffset, position)` uses `WriteAt` (no shared cursor).
  - `Lookup(target)` is a binary search for the largest entry `<= target` ("floor") — the algorithm that supports both dense and sparse indexes.
- Wired into `Segment`:
  - `Open` opens both files; `recover` now also **rebuilds** missing index entries from the `.log` (handles deleted or truncated indexes).
  - `Append` writes the `.log` entry first, then the index entry (so a crash between them is recoverable).
  - `Read` uses `Lookup` then scans forward in the `.log` — O(log n) instead of O(n).
  - `Close` closes both files.
- 6 new tests: file creation, growth, random-access reads with variable payloads, index rebuild after delete, partial-index rebuild, and direct floor-lookup correctness.

### Kafka concepts introduced
- **Sidecar index** mapping offset → byte position; fixed entry size enables binary search by entry number.
- **Relative offsets** in the index (so 4-byte fields suffice).
- **Floor lookup** — the algorithm that works for both dense and sparse indexes; flip a write-side policy to get sparse, the read path is unchanged.
- **The index is a regenerable cache; the `.log` is truth.** Rebuild on startup is a normal part of recovery.
- **Write order matters**: `.log` before index so any crash leaves an over-counted `.log` (recoverable) and never an index entry pointing at non-existent data.

## Step 3 — On-disk segment (durability)

**Commit:** [`8cf35c7`](https://github.com/anuragsoni300/Kafka-golang/commit/8cf35c7)

### Added
- `log/segment/` package with `segment.Segment` — one append-only file on disk.
  - On-disk format: length-prefixed records (4-byte big-endian length + payload).
  - Files named `<baseOffset:20d>.log` (matches Kafka).
  - `Open(dir, baseOffset)` creates/opens and **recovers** by scanning the file from byte 0, truncating any trailing partial write.
  - `Append(value)` writes length-prefix + payload in one `Write` call (no torn frames between concurrent readers).
  - `Read(offset)` does an O(n) scan — deliberately, to motivate the index in Step 4.
  - `Sync()` exposed separately so callers choose durability vs throughput (mirrors Kafka `acks=1` vs `acks=all` + `log.flush.*`).
  - `Close()` syncs then closes.
- Tests: round-trip, persistence across reopen, **crash recovery from partial write**, out-of-range both sides, filename convention.

### Kafka concepts introduced
- **Segments** — splitting a partition's log into fixed-size files (cheap retention deletes, immutable older files unlock zero-copy/replication).
- **Length-prefix framing** — how variable-length records live in a flat file.
- **Sequential writes are fast** — why disk-backed Kafka isn't slow.
- **Page cache + replication ≈ durability without fsync-per-write** — the durability/throughput knob.
- **Log recovery on startup** — scan the tail, truncate partial writes.
- **Big-endian on-disk format** matches future wire format.

## Step 2 — Fetch API: batch reads & pull-based consumers

**Commit:** [`dfd13bd`](https://github.com/anuragsoni300/Kafka-golang/commit/dfd13bd)

### Added
- `log.Log.ReadFrom(offset, maxRecords)` — returns a batch of records starting at `offset`.
  - Returns an empty batch (no error) when `offset == Len()` (the "caught up" case a polling consumer hits constantly).
  - Returns `ErrOffsetOutOfRange` only when `offset > Len()`.
  - Deep-copies each `Record.Value` so callers can't mutate internal storage (caught by a test).
- Tests: batch read, truncation at end, caught-up read, past-end read, defensive-copy check.

### Kafka concepts introduced
- **Fetch API** — consumers request batches starting at an offset.
- **Pull vs push** — backpressure is automatic, broker stays stateless about consumers.
- **Batching** — one round-trip per batch instead of per record; foundation for sequential disk reads and zero-copy (`sendfile`) later.
- "Caught up" reads at LEO are normal, not errors.

## Step 1 — In-memory commit log

**Commit:** [`62832ff`](https://github.com/anuragsoni300/Kafka-golang/commit/62832ff)

### Added
- `log/log.go` — in-memory append-only log with `Append`, `Read`, `Len`.
  - `Record` struct (offset + value).
  - `sync.RWMutex` for safe concurrent producers/consumers.
  - `ErrOffsetOutOfRange` mirroring Kafka's `OFFSET_OUT_OF_RANGE`.
- `log/log_test.go` — tests covering sequential offsets, round-trip reads, out-of-range reads, and concurrent appends (with `-race`).
- `go.mod` — module `github.com/ansoni/kafka-scratch`.
- `README.md`, `CHANGELOG.md`, `.gitignore`.

### Kafka concepts introduced
- Commit log (append-only).
- Server-assigned offsets → strict ordering within a partition.
- Stateless broker w.r.t. consumers (consumer tracks its own position).
- Log End Offset (LEO).
- `OFFSET_OUT_OF_RANGE` error.
