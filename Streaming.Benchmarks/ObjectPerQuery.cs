using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Rows
{
    [Benchmark]
    public async Task ObjectPerQuery()
    {
        await Db.ProcessObjectPerQueryAsync(Command, Pool, Fill, Accept);
        Verify();
    }
}
