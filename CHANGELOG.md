# Changelog

All notable changes to this project will be documented here.
Each entry links the commit hash to the Kafka concept being learned.

The format is loosely based on [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

_(Things in progress will appear here before they are committed.)_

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
