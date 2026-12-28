Run `dotnet run -c Release --project Streaming.Benchmarks` from the repository root.
The .NET 9 extension uses Dapper for commands and a caller-provided typed mapper.
Overwrite every field on every call. Do not retain the row past the awaited callback.
For parallel processing copy the data or transfer explicit ownership separately.

The benchmark uses a single-slot external pool with atomic rent and return.

SQLite in memory, 100,000 ordered rows (Int64 and alternating nullable Int64).
Three warmups and nine measured scans per mode, rotating order. Independent medians
of elapsed time and process-wide managed allocations, including query setup.
Checks for null handling, errors and cancellation precede timing. Each scan validates
count and checksum. TypedNew isolates the effect of changing the mapper.
SQLite async reads usually complete synchronously. Results exclude network latency,
large strings, provider-specific buffering and contention. Sample on Linux x64, SDK 9.0.321:

```
Dapper: 52.02 ms, 76.015 B/row
TypedNew: 38.30 ms, 40.010 B/row
QueryPool: 35.60 ms, 0.011 B/row
```
