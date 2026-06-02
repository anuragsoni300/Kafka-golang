# Kafka from Scratch (in Go)

A learning project: build a minimal Kafka clone in Go, one function at a time, with every design decision explained in the code itself.

The goal is **understanding**, not production use. Every file is heavily commented with *what* it does, *why* it exists, and *what Kafka calls it*.

## Roadmap

We build Kafka in layers. Each step teaches a real Kafka concept:

| Step | What we build | Kafka concept |
|-----:|---------------|---------------|
|  1   | In-memory append-only log | The **commit log** |
|  2   | Batch reads from an offset | **Fetch API**, pull-based consumers |
|  3   | Persist log to disk (segment file) | **Log segments** |
|  4   | Index file (offset → file position) | **Sparse index** |
|  5   | Multiple segments + rolling | **Segment rolling & retention** |
|  6   | Named logs | **Topics** |
|  7   | Multiple logs per topic | **Partitions** |
|  8   | TCP server with a wire protocol | **Broker** |
|  9   | Producer & consumer clients | **Clients** |
| 10   | Consumer group offset tracking | **Consumer groups** |
| 11   | Cross-broker replication | **Leader / follower replication** |
| 12   | Leader election | **Controller / KRaft basics** |

See `CHANGELOG.md` for what's done so far.

## Layout

```
kafka-scratch/
├── log/
│   ├── log.go            # In-memory commit log (Steps 1–2)
│   └── segment/          # On-disk segment file (Steps 3–4)
├── README.md
└── CHANGELOG.md
```

More packages (`broker/`, `topic/`, `net/`, `client/` …) will be added in later steps.

## Running

```sh
# run all tests with the race detector
go test -race ./...
```

## Conventions

- Every exported type and function has a `// WHY ...` block explaining the design choice.
- Tests double as runnable documentation.
- One commit per step (or per meaningful sub-step), recorded in `CHANGELOG.md` with its commit hash.
