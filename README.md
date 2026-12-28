# tsdb

`tsdb` is an embedded, file-based, columnar time-series database for Go. It
stores named streams of fixed-layout records in a local directory, preserves
exact write order, compresses data with columnar preconditioning plus raw
deflate, and holds one batch per open stream in memory. It starts no
goroutines.

- Pure Go, `CGO_ENABLED=0` friendly (Linux, macOS, BSD, Windows). The only
  dependency is [dnum](https://github.com/pequin/dnum), which itself needs only
  the standard library.
- Exact decimal numbers: a `dnum.Decimal` field reads back equal, and real
  trades took about half the space they take as `float64`.
- One immutable `schema` file plus append-only, numbered `.dat` segment files.
- Strictly typed rows: you write and read your own value structs.
- Safe for concurrent use: any number of goroutines may share a `Writer` or a `Reader`.
- Crash safe: a torn tail left by a power loss is truncated on the next writer open; damage with data after it is reported, never cut off.
- A documented binary format that other languages can read directly.

## Installation

```sh
go get github.com/pequin/tsdb@alpha
```

Requires Go 1.27 or newer.

## Quick Start

### Create a database

A database is created once. Every store (table) is backed by an exported value
struct and two sizes: the uncompressed batch held in RAM before it is written,
and the target size of each segment file on disk.

```go
package main

import (
	"log"

	"github.com/pequin/dnum"
	"github.com/pequin/tsdb"
)

type Trade struct {
	Price  dnum.Decimal
	Amount dnum.Decimal
	Buy    bool // the taker bought
	ID     uint64
}

type Book struct {
	Bids [20]dnum.Decimal
	Asks [20]dnum.Decimal
}

func main() {
	b := tsdb.New("./market")
	b.Schema("trades", Trade{}, 1*tsdb.MB, 256*tsdb.MB)
	b.Schema("books", Book{}, 4*tsdb.MB, 1*tsdb.GB)
	if err := b.Create(); err != nil {
		log.Fatal(err)
	}
}
```

`Create` validates everything first and touches the filesystem only when all
stores are valid. It returns `ErrAlreadyExists` if a database already exists
at the path.

Store names are 1 to 64 bytes of `[a-z0-9_-]`, start with a letter or digit,
and must not be a Windows device name (`con`, `prn`, `aux`, `nul`,
`com0`..`com9`, `lpt0`..`lpt9`), so every database works on every platform.

### Write

```go
db, err := tsdb.Open("./market")
if err != nil {
	log.Fatal(err)
}
defer db.Close()

trades, err := tsdb.Store[Trade](db, "trades")
if err != nil {
	log.Fatal(err)
}

w, err := trades.Writer()
if err != nil {
	log.Fatal(err)
}
defer w.Close()

price, err := dnum.Parse("44925.10")
if err != nil {
	log.Fatal(err)
}
amount, err := dnum.Parse("0.25")
if err != nil {
	log.Fatal(err)
}

// Write may be called from many goroutines; records are stored in arrival order.
if err := w.Write(time.Now(), Trade{Price: price, Amount: amount, Buy: true, ID: 42}); err != nil {
	log.Print(err)
}

// Make everything written so far durable.
if err := w.Flush(); err != nil {
	log.Print(err)
}
```

Batching is automatic: once a batch reaches its configured size it is encoded,
compressed, and appended to the active segment, which rotates automatically
when it reaches its target size. `Close` writes any partial batch, fsyncs, and
releases the store.

A record is durable after the next successful `Flush` or `Close`, not before: a
partial batch stays in memory for as long as it takes to fill. So call `Flush`
as often as you can afford to lose what came since. If an fsync fails, the
writer gives up: every call returns `ErrWriterFailed`, what was written since
the last successful `Flush` is lost, and the next writer goes on from there.

While the disk is busy, `Write` and `Flush` wait for it; nothing is dropped and
no memory piles up here. A program that must not wait keeps a queue of its own.

Each record carries a system timestamp managed by `tsdb`. Timestamps must be
non-zero, representable as `int64` Unix nanoseconds, and non-decreasing per
store (equal timestamps are allowed); an earlier timestamp returns
`ErrTimestampOutOfOrder` and leaves the store unchanged.

### Read

```go
from := time.Now().Add(-time.Hour)
r, err := trades.Reader(from, time.Time{}) // zero bound = open-ended
if err != nil {
	log.Fatal(err)
}
defer r.Close()

for {
	ts, trade, err := r.Read()
	if err != nil {
		log.Fatal(err)
	}
	if ts.IsZero() {
		break // end of the available range
	}
	_ = trade
}
```

- The window `[from, to]` is inclusive; a zero `from` starts at the first
  record, a zero `to` reads through the latest record.
- The first matching segment is found with a binary search over segment
  headers, and frames outside the window are skipped without decompression.
- The end of the range is signaled by a zero timestamp with a nil error;
  `io.EOF` is never returned.
- An open-ended reader tails the store: after it reports the end, later calls
  return records flushed by a writer in the meantime.
- Returned timestamps are always in UTC.

### Retention

```go
// Remove closed segments whose records are all older than 30 days.
err := w.DeleteBefore(time.Now().AddDate(0, 0, -30))
```

Segments are removed strictly from the oldest one upward and the active
segment is never removed. A reader that falls behind a deleted segment gets
`ErrSegmentDeleted` instead of silently skipping data.

## Row Struct Rules

Row structs are validated when a store is defined and again when it is opened:

- Must be a non-empty value struct (pass `Trade{}`, not `&Trade{}`).
- Every field must be exported and named explicitly (no embedded or blank fields).
- Allowed field types: `int64`, `uint64`, `float64`, `float32`, `uint8`
  (`byte`), `bool`, `dnum.Decimal`, and fixed one-dimensional arrays of them
  such as `[20]dnum.Decimal` or `[320]float32`.
- Rejected: `int`, `uint`, `int32`, `uint32`, `string`, slices, pointers, maps,
  other nested structs, multi-dimensional arrays, and user-defined named types.
- At most 65535 scalar columns per store.

`tsdb.Store[T]` returns `ErrSchemaMismatch` unless `T` has exactly the stored
field names, types, array lengths, and order.

A `dnum.Decimal` has no value for "no data", as `NaN` is in a `float64`: its
zero value is the number 0. Where a number may be missing, add a `bool` field.

## Sizing

| Parameter     | Constraint                                     |
| ------------- | ---------------------------------------------- |
| `batchSize`   | `rowBytes <= batchSize <= 512 MiB`             |
| `segmentSize` | `batchSize <= segmentSize <= 2^62` bytes       |

`rowBytes` is 8 bytes for the timestamp plus the packed size of all fields,
where a `dnum.Decimal` counts as 9 bytes and a `bool` as 1. In memory a
`dnum.Decimal` takes 16, so a batch of them needs up to 1.8 times `batchSize`.
A batch holds `batchSize / rowBytes` rows; it is the unit of compression. An
open writer keeps one batch in memory; the buffers for compression, some three
batches more, are shared by all writers. An open reader keeps up to three
batches: compressed, uncompressed and as rows. Opening a writer reads the whole
active segment to verify it, so with many stores keep segments moderate.

## Concurrency and Lifecycle

- One `Writer` per store at a time, enforced inside the process and across
  processes by a non-blocking kernel lock on `<store>/.lock`. A second writer
  gets `ErrWriterAlreadyOpen`; the lock disappears with the owning process.
- Any number of readers, in any process, may read while a writer appends.
  Readers in the same `DB` as the writer never observe a frame that is still
  being written. A reader in another process can catch an append in flight at
  the very tail and report `ErrCorruptDatabase`; its position is unchanged, so
  a later `Read` continues once the frame is complete.
- All methods of `Writer` and `Reader` are safe for concurrent use, including
  `Close`, which is idempotent. After `Close`, operations return `ErrClosed`.
- `DB.Close` closes every writer and reader opened through it, flushing
  pending writer batches, and waits for writers and readers that are still
  being opened concurrently.

## Platform Support

| Platform                                                    | Writer lock                                  |
| ----------------------------------------------------------- | -------------------------------------------- |
| Linux, Android, macOS, iOS, FreeBSD, OpenBSD, NetBSD, DragonFly BSD, illumos | `flock(LOCK_EX \| LOCK_NB)`                  |
| Solaris, AIX                                                | `fcntl(F_SETLK)` plus an in-process registry |
| Windows                                                     | `LockFileEx` (exclusive, fail immediately)   |
| Other (`js`, `wasip1`, `plan9`)                             | Unsupported: `Writer` returns an error wrapping `errors.ErrUnsupported`; readers work |

On Windows every segment handle is opened with
`FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`, and retention removes
segments with POSIX delete semantics (`FileDispositionInfoEx`), so a deleted
segment disappears from the directory immediately even while readers still
hold it open. On volumes or Windows versions without POSIX deletion, a segment
is deleted only when no reader holds it open; otherwise `DeleteBefore` returns
the sharing-violation error, leaves the file intact, and can simply be retried
later.

## Errors

| Error                    | Meaning                                                        |
| ------------------------ | -------------------------------------------------------------- |
| `ErrAlreadyExists`       | `Create` target already holds a database or other files        |
| `ErrNotFound`            | Missing database directory, schema file, or store              |
| `ErrInvalidSchema`       | Invalid store name, sizes, or row struct                       |
| `ErrSchemaMismatch`      | Row struct differs from the stored definition                  |
| `ErrInvalidTimestamp`    | Zero, out-of-range, or inverted timestamp argument             |
| `ErrTimestampOutOfOrder` | Write earlier than the latest stored record                    |
| `ErrWriterAlreadyOpen`   | Another writer holds the store                                 |
| `ErrWriterFailed`        | An fsync failed; close the writer and open another             |
| `ErrSegmentDeleted`      | A lagging reader reached a segment removed by `DeleteBefore`   |
| `ErrCorruptDatabase`     | Integrity violation in the schema or segment files             |
| `ErrClosed`              | Operation on a closed database, writer, or reader              |

All errors are checkable with `errors.Is`.

## On-Disk Format

All integers are little-endian. A database directory contains:

```text
<db>/schema                      immutable store definitions
<db>/<store>/.lock               writer lock file
<db>/<store>/00000000000000000001.dat
<db>/<store>/00000000000000000002.dat
```

Segment names are 20-digit zero-padded `uint64` IDs, so lexical order equals
numeric order. IDs are contiguous; old segments are only removed from the front.
Files with other names are ignored.

### Schema file

```text
magic        [4]byte  "TSDB"
version      uint8    1
storeCount   uint16
stores       storeCount x {
    nameLen      uint8,  name [nameLen]byte
    codec        uint8   1 = raw deflate
    batchSize    uint64
    segmentSize  uint64
    runCount     uint16
    runs         runCount x {
        colType     uint8   1=int64 2=uint64 3=float64 4=float32 5=uint8 6=decimal 7=bool
        fieldCount  uint16
        fields      fieldCount x { nameLen uint8, name [nameLen]byte, elemCount uint32 }
    }
}
crc32        uint32   CRC-32 IEEE of all preceding bytes
```

Consecutive fields of the same type are grouped into one run.

### Segment files

A `.dat` file is a plain sequence of frames, one per batch:

```text
+0   size    uint32   compressed payload length
+4   rows    uint32   records in the batch
+8   minTs   int64    first timestamp (UTC Unix nanoseconds)
+16  maxTs   int64    last timestamp
+24  crc32   uint32   CRC-32 IEEE of bytes [0:24] followed by the payload
+28  payload [size]byte
```

The payload is a raw RFC 1951 deflate stream that inflates to exactly
`rows * rowBytes` bytes laid out column by column: the timestamp column first,
then every field in declaration order, with each element of an array field
stored as its own column. Each column is preconditioned independently per
batch:

- `int64`, `uint64`, timestamps: first-order delta with wrapping `uint64`
  arithmetic, then an 8-lane byte-stream split.
- `float64`: XOR with the previous value's IEEE-754 bits, then an 8-lane split.
- `float32`: XOR with the previous value's bits, then a 4-lane split.
- `uint8`: raw bytes.
- `bool`: one byte, 0 or 1. Another value is damage.
- decimal (`dnum.Decimal`): 9 bytes a row. First the mantissas, stored like
  `int64`, then one byte of decimal places for each row, 0 to 18. The number is
  `mantissa / 10^places`. The writer brings all mantissas of the column to the
  largest number of places in it, so 1.5 and 1.25 are 150 and 125 with 2 places;
  if one of them does not fit into `int64`, every row keeps its own places. A
  reader need not tell the two apart. The mantissa -2^63 is damage.

A byte-stream split stores byte lane `b` of row `i` at `column[b*rows + i]`.

Reading a frame from Python, for example:

```python
import struct, zlib

def read_frame(f):
    hdr = f.read(28)
    if not hdr:
        return None
    size, rows, min_ts, max_ts, crc = struct.unpack("<IIqqI", hdr)
    payload = f.read(size)
    if zlib.crc32(payload, zlib.crc32(hdr[:24])) != crc:
        raise ValueError("checksum mismatch")
    return rows, zlib.decompress(payload, wbits=-15)
```

## Crash Recovery

Every frame is appended with a single write and carries a checksum. When a
writer opens a store it validates the last segment frame by frame and truncates
any torn or corrupt tail, then continues appending after the last intact frame,
preserving the monotonic timestamp floor even across a segment boundary.
On Linux and Windows it reads that segment from the disk and not from memory:
after a failed fsync the system can hold data that the disk has never got. So
opening a writer takes as long as reading one segment.
Readers never modify files; damaged data is reported as `ErrCorruptDatabase`.

## Non-Goals

- No network server, replication, or client protocol.
- No compaction, merging, or reordering: disk order is always write order.
- No query language, rollups, or secondary indexes beyond time.
- No dynamic schemas, variable-length columns, or schema changes after creation.

## License

Copyright 2026 Vasiliy Vdovin

Licensed under the [Apache License, Version 2.0](LICENSE).
