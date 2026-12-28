using BenchmarkDotNet.Attributes;
using Dapper;
using Microsoft.Extensions.ObjectPool;

public partial class Batches
{
    private readonly ObjectPool<Row[]> batches = new DefaultObjectPool<Row[]>(new RowBatchPolicy<Row>(BatchSize));

    [Benchmark]
    public async Task ObjectBatch()
    {
        await Db.ProcessObjectBatchesAsync(Command, batches, Fill, AcceptRows);
        Verify();
    }
}
