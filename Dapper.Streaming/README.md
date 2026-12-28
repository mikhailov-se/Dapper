# Sequential streaming experiments

All ten variants use the public Dapper command API. The extension targets .NET 9.
Each numbered branch contains one experiment with its tests and BenchmarkDotNet
case. The `streaming/compare-pools` branch brings them together.
See [measurements and reproduction instructions](../Streaming.Benchmarks/README.md).

| Branch under `streaming/` | Extension method | Storage and lifetime |
| --- | --- | --- |
| `01-object-row` | `ProcessObjectPerRowAsync` | One object checkout per row. The policy runs between callbacks. |
| `02-object-query` | `ProcessObjectPerQueryAsync` | One checkout per nonempty query with a manual mapper. |
| `03-object-mapped` | `ProcessMappedObjectAsync` | One checkout per nonempty query with compiled property setters. |
| `04-array-values` | `ProcessValueBatchesAsync` | One array of structs per nonempty query. |
| `05-object-batch` | `ProcessObjectBatchesAsync` | A preconstructed array of DTOs stays together in an object pool. |
| `06-hybrid-batch` | `ProcessHybridBatchesAsync` | A reference array and one borrowed DTO per occupied slot. |
| `07-array-columns` | `ProcessColumnBatchesAsync` | Two parallel arrays for a two-column projection. |
| `08-array-blob-row` | `ProcessBlobPerRowAsync` | A byte array per nonempty payload. |
| `09-array-blob-query` | `ProcessBlobPerQueryAsync` | An array shared across rows, replaced when capacity is insufficient. |
| `10-array-blob-chunks` | `ProcessBlobChunksAsync` | One bounded buffer for streams of unknown length. |

## Ownership

Supply the pools directly or register them in your application's DI container.
They can outlive a query. A consumer can await I/O, but it must finish with the
borrowed data before returning. Copy data before caching it or sending it to a
queue. For independent retained objects, use Dapper's `QueryUnbufferedAsync<T>`.
A slow consumer keeps the connection open. Commands are input-only, processing
the first result set. Use the cancellation token on `CommandDefinition`.

Map fields in ordinal order for sequential access. Always overwrite nullable
members. A pool's return policy runs when its lease ends, which can be many
rows later. Use exclusive leases, nonthrowing reset policies and separate
connections for concurrent queries. Array returns request clearing. ArrayPool
can give a larger bucket than requested, so only the logical slice is valid.
A slice is a lifetime convention and does not isolate untrusted consumers.

## Combine ObjectPool and ArrayPool

This example uses `Microsoft.Extensions.ObjectPool` and `System.Buffers`.
The external pool can retain enough instances for a full batch. Adjust retention
for expected concurrent readers. A limit on retained objects does not cap active leases.

```csharp
var objects = new DefaultObjectPool<Item>(
    new DefaultPooledObjectPolicy<Item>(), maximumRetained: 256);
var arrays = ArrayPool<Item>.Shared;
var command = new CommandDefinition(
    "select Id, Amount from items order by Id", cancellationToken: token);

await connection.ProcessHybridBatchesAsync(command, 256, arrays, objects,
    static (reader, row) =>
    {
        row.Id = reader.GetInt64(0);
        row.Amount = reader.IsDBNull(1) ? null : reader.GetInt64(1);
    },
    (batch, ct) => WriteBatchAsync(batch, ct));

public sealed class Item : IResettable
{
    public long Id { get; set; }
    public long? Amount { get; set; }

    public bool TryReset()
    {
        Id = default;
        Amount = null;
        return true;
    }
}
```

`WriteBatchAsync` is an application callback returning `ValueTask` and accepting
`ReadOnlyMemory<Item>` and a `CancellationToken`. The last batch can be short.
The hybrid implementation gets objects lazily. Even a failure during a partial
fill returns the borrowed prefix and the array.

## Automatic mapping

Reuse a `PooledRowMap<Item>` with `ProcessMappedObjectAsync`. It caches a single
projection and recompiles on column name, order or type-map changes. Use plain
mutable DTOs with public setters and select each writable property exactly once.
SQL NULL writes the property's default. Provider `GetFieldValue<T>` must support
the underlying type. Constructor binding, coercions and Dapper type handlers
are outside this experiment. Use a manual mapper for other shapes.

## Binary data

For whole payloads select the key, a nullable Int64 byte count and the payload in
that order. For SQLite use `select Id, length(Payload), Payload from blobs`
with ordinal 2. The byte count must describe the actual data. Set a maximum to
reject large rows before renting. With a non-seekable stream the provider's
projected length is authoritative. The array can stay large after an outlier in
variant 09.

For chunks use `select Id, Payload from blobs` and ordinal 1. A nonempty slice
contains data. An empty slice ends a non-null payload, including a zero-byte one.
A single null signals SQL NULL. For example, this copies one payload to a destination
stream without first querying its length.

```csharp
await connection.ProcessBlobChunksAsync(
    new CommandDefinition("select Id, Payload from blobs where Id = @id",
        new { id }, cancellationToken: token),
    1, 8192, ArrayPool<byte>.Shared, static reader => reader.GetInt64(0),
    (_, bytes, ct) => bytes is { Length: > 0 }
        ? destination.WriteAsync(bytes.Value, ct)
        : ValueTask.CompletedTask);
```

The example treats NULL and empty as zero bytes. The application buffer is bounded.
Actual provider memory depends on `GetStream` support. SQLite needs the rowid or
its integer primary key alias in the projection for incremental BLOB access.
