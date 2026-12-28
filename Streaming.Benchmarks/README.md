# Pool experiments

From the repository root with .NET SDK 9, run

```sh
dotnet test -c Release tests/Dapper.Streaming.Tests
dotnet run -c Release --project Streaming.Benchmarks
```

Append `-- --filter 'Rows.*'`, `'Batches.*'` or `'Blobs.*'` for a single workload.
Each benchmark operation scans a full in-memory SQLite result and verifies the
row count and a checksum. BenchmarkDotNet uses one launch, three warmup and nine
measurement iterations with three scans per iteration. Allocations include managed
query setup and provider work. Pools are warm and uncontended. SQLite usually
completes asynchronous calls synchronously. Recheck on the target provider.

* Rows reads 100,000 ordered integer keys and alternating nullable amounts.
* Batches uses the same projection with 256 rows per batch and a final short batch.
* Blobs reads 2,048 keys with NULL, empty and non-empty payloads up to 96 KiB.
  It consumes every byte. The primary key allows SQLite to stream the payload.

The extension targets .NET 9. Supply a pool at the call site and await the consumer.
Never retain a DTO, reader, array or slice across callbacks. A mapper must set all
fields on every row. Use thread-safe pools with a nonthrowing reset policy.
Only the first result set of input-only commands is supported.

## Results

The [branch index and examples](../Dapper.Streaming/README.md) cover all ten variants.
The tables preserve the original three independent BenchmarkDotNet 0.14.0 runs
on Debian 13 x64 with SDK 9.0.321 and runtime 9.0.23. All 18 cases completed
each time. Each time column is the reported median of one run. The last two
columns give the median across the three runs of the time and managed allocations
per **full scan**. Values are rounded as in the BenchmarkDotNet reports. High
process priority was unavailable. Treat small timing differences with caution
on a shared machine.

When restoring the branches, we ran all 58 SQLite tests and repeated the full
benchmark suite three times. [Per-run measurements](measurements.csv) contain
the fresh results for the restored code, including means and standard deviations.
The tables below describe the earlier runs, so the timings can differ.

Pool warmup, construction, expression compilation, retained capacity and SQLite's
native allocations are outside the reported allocation counts. The numeric tests
use typed reads. Comparing the same mapper with and without reuse isolates the
effect of object lifetime. BLOB tests read every byte, including 96 KiB values.
The whole-stream cases project the payload length. Dapper and the 8 KiB chunk
reader use just the key and payload.

### Rows

| Benchmark | Run 1, ms | Run 2, ms | Run 3, ms | Median, ms | Allocated, KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| DapperUnbuffered | 49.46 | 47.51 | 50.46 | 49.46 | 7423.58 |
| NewPerRow | 37.76 | 36.67 | 36.87 | 36.87 | 3907.47 |
| NewPerQuery | 71.69 | 34.16 | 35.76 | 35.76 | 1.26 |
| ObjectPerRow | 38.63 | 36.37 | 36.72 | 36.72 | 1.29 |
| ObjectPerQuery | 37.33 | 34.78 | 35.70 | 35.70 | 1.29 |
| MappedObject | 44.63 | 45.10 | 42.83 | 44.63 | 1.40 |

### Batches

| Benchmark | Run 1, ms | Run 2, ms | Run 3, ms | Median, ms | Allocated, KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| NewArrayPerBatch | 36.78 | 36.71 | 36.02 | 36.71 | 2356.39 |
| NewArrayPerQuery | 36.32 | 34.83 | 35.30 | 35.30 | 7.25 |
| NewRowsPerBatch | 37.01 | 36.44 | 35.97 | 36.44 | 4698.64 |
| ValueBatch | 37.17 | 35.73 | 36.06 | 36.06 | 1.56 |
| ObjectBatch | 34.86 | 33.67 | 41.47 | 34.86 | 1.45 |
| HybridBatch | 36.12 | 36.06 | 36.14 | 36.12 | 1.58 |
| ColumnBatch | 36.07 | 36.01 | 36.47 | 36.07 | 1.68 |

### Blobs

| Benchmark | Run 1, ms | Run 2, ms | Run 3, ms | Median, ms | Allocated, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| DapperUnbuffered | 39.18 | 36.28 | 37.20 | 37.20 | 13.54 |
| NewBufferPerBlob | 50.99 | 50.85 | 48.59 | 50.85 | 14.35 |
| BlobPerRow | 55.12 | 55.73 | 51.65 | 55.12 | 1.19 |
| BlobPerQuery | 53.84 | 52.64 | 48.42 | 52.64 | 1.19 |
| BlobChunks | 48.54 | 41.66 | 42.16 | 42.16 | 1.27 |

## Choosing a lifetime

* A single new DTO per query was as economical as borrowing a small DTO here.
  The main savings came from avoiding per-row construction and reading typed
  values. For expensive initialization or externally managed policies, try 02.
  For mutable POCOs with a stable shape, 03 avoids writing the mapper by hand.
* Reuse a struct array (04) for simple batches. For reference types, 05 amortizes
  construction of full batches and 06 borrows only the occupied slots. Here 06
  reduced allocations from 4698.64 to 1.58 KiB compared with NewRowsPerBatch.
  Neither the timing noise nor the allocation figures justify a universal speed ranking.
* For unknown payload lengths, 10 bounds the application's working slice to 8 KiB
  in this test. For whole payloads, 08 and 09 reduced managed allocations substantially
  relative to both controls. Dapper's byte arrays were faster in this SQLite workload.
  Check retained memory and concurrent reader counts before selecting a pool policy.
