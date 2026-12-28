using System.Buffers;
using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Batches
{
    [Benchmark]
    public async Task ValueBatch()
    {
        await Db.ProcessValueBatchesAsync(Command, BatchSize, ArrayPool<Item>.Shared, Map, AcceptItems);
        Verify();
    }
}
