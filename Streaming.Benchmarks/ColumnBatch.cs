using System.Buffers;
using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Batches
{
    private ValueTask AcceptColumns(ReadOnlyMemory<long> ids, ReadOnlyMemory<long?> amounts, CancellationToken token)
    {
        for (int i = 0; i < ids.Length; i++) Add(ids.Span[i], amounts.Span[i]);
        return default;
    }

    [Benchmark]
    public async Task ColumnBatch()
    {
        await Db.ProcessColumnBatchesAsync(Command, BatchSize, ArrayPool<long>.Shared, ArrayPool<long?>.Shared,
            static r => (r.GetInt64(0), r.IsDBNull(1) ? null : r.GetInt64(1)), AcceptColumns);
        Verify();
    }
}
