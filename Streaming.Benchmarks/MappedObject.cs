using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Rows
{
    private readonly PooledRowMap<Row> map = new();

    [Benchmark]
    public async Task MappedObject()
    {
        await Db.ProcessMappedObjectAsync(Command, Pool, map, Accept);
        Verify();
    }
}
