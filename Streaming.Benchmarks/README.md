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
