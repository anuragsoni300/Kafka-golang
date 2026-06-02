# Changelog

All notable changes to this project will be documented here.
Each entry links the commit hash to the Kafka concept being learned.

The format is loosely based on [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

_(Things in progress will appear here before they are committed.)_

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
