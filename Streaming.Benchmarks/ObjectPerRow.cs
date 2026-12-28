using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Rows
{
    [Benchmark]
    public async Task ObjectPerRow()
    {
        await Db.ProcessObjectPerRowAsync(Command, Pool, Fill, Accept);
        Verify();
    }
}
