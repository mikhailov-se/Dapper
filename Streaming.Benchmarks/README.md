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

## Pooled mapper comparison

Run from the repository root with the .NET 9 SDK.

```sh
dotnet test tests/Dapper.Streaming.Tests -c Release
dotnet run -c Release --project Streaming.Benchmarks -- --filter 'Mapper*'
```

The benchmark project pins the two reference implementations under
[`Baselines`](Baselines). Only their namespaces differ from the linked sources,
so all versions run against the same Dapper core, provider, SQL and result checks.

| Case | What it measures |
| --- | --- |
| Pr10Expressions | [PR 10 at 1bf7a9f](https://github.com/mikhailov-se/Dapper/tree/1bf7a9fecd267c006f7879d66098be738c5a7cdb/Dapper.Streaming) with compiled expressions and Dapper's wrapped reader |
| ExpressionsDirectReader | PR 10's expression mapper with the same direct reader loop as the emitted versions |
| EmittedIL | DynamicMethod with provider GetFieldValue and direct reader access, the new default |
| EmittedILTyped | The emitted mapper with UseTypedGetters enabled |
| Pr13Reuse | [PR 13 at e6b1d51](https://github.com/mikhailov-se/Dapper/tree/e6b1d51d8fad3221a1d0ad8cb91223eeabbe9007/Dapper.Streaming) with a caller-owned DTO and handwritten Fill |

Reuse the same `PooledRowMap<T>` for a stable projection. A change in column
order, names or Dapper type map triggers a new binding. Both emitted paths
check SQL NULL on every column, assign the property default on NULL and invoke
public setters. Dapper still owns command disposal. The mapper uses interpreted
expressions when the runtime disables dynamic code generation.

```csharp
var map = new PooledRowMap<Row>();
await connection.ProcessMappedObjectAsync(command, pool, map, consume);
```

Opt into `new PooledRowMap<Row> { UseTypedGetters = true }` only when the provider's
typed getters support the projection. A provider may handle conversions differently
in `GetInt64` and `GetFieldValue<long>`. Other types still use GetFieldValue.
The manual PR 13 case assumes a non-null key, skips that null check and uses
its original async reader disposal. Compare EmittedIL with ExpressionsDirectReader
to isolate code generation from the change in reader access.

### Measurements

BenchmarkDotNet 0.14.0, SDK 9.0.321, .NET 9.0.23, Microsoft.Data.Sqlite 9.0.1,
Linux x64. Five independent runs, each with three warmups and nine measured
iterations. Tables show each run's median and the median across runs of time
and managed allocations. [Raw summaries](mapper-measurements.csv) include means
and standard deviations. Host scheduling affects timing. SQLite reads typically
complete synchronously and native memory is excluded.

* MapperComparison reuses the binding across scans of 100,000 rows, including
  alternating nullable amounts. Values are per full scan.
* MapperFirstUse creates a fresh automatic mapper on each one-row query with
  a warm pool and open connection. Each invocation repeats 64 queries and
  reports a single query. This includes binding and execution, excluding process
  startup. The manual case keeps a caller-owned DTO and has no binding cost.

#### MapperComparison (ms per query)

| Case | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 | Median | Allocated (KiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Pr10Expressions | 61.38 | 69.82 | 65.96 | 53.40 | 52.79 | 61.38 | 1.40 |
| ExpressionsDirectReader | 52.99 | 81.98 | 50.67 | 71.98 | 61.38 | 61.38 | 1.40 |
| EmittedIL | 58.90 | 63.26 | 53.02 | 54.27 | 55.75 | 55.75 | 1.40 |
| EmittedILTyped | 61.42 | 53.68 | 53.68 | 58.67 | 56.29 | 56.29 | 1.40 |
| Pr13Reuse | 44.54 | 43.55 | 72.66 | 48.02 | 47.71 | 47.71 | 1.29 |

#### MapperFirstUse (µs per query)

| Case | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 | Median | Allocated (KiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Pr10Expressions | 570.19 | 487.36 | 541.22 | 579.97 | 544.43 | 544.43 | 14.33 |
| ExpressionsDirectReader | 515.08 | 477.25 | 543.84 | 548.59 | 564.96 | 543.84 | 14.33 |
| EmittedIL | 317.73 | 388.29 | 323.51 | 405.71 | 421.98 | 388.29 | 4.28 |
| EmittedILTyped | 338.75 | 316.59 | 305.62 | 337.07 | 353.22 | 337.07 | 3.89 |
| Pr13Reuse | 11.58 | 11.84 | 21.69 | 10.90 | 14.27 | 11.84 | 1.06 |

With a fresh automatic map, the default IL path reduced median time by 28.7%
and managed allocations by 70.1% relative to PR 10. It was faster on that
workload in every run, including against the direct-reader expression control.
On the 100,000-row scan, its median was 9.2% lower than PR 10 with identical
median allocations. It won three of five runs, so the improvement there is
less certain. The handwritten PR 13 mapper had the lowest median scan time.
