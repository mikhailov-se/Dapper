using System.Buffers;
using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Batches
{
    [Benchmark]
    public async Task HybridBatch()
    {
        await Db.ProcessHybridBatchesAsync(Command, BatchSize, ArrayPool<Row>.Shared, Pool, Fill, AcceptRows);
        Verify();
    }
}
