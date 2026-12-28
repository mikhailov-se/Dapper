using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Rows : Numbers
{
    private ValueTask Accept(Row row, CancellationToken token)
    {
        Add(row.Id, row.Amount);
        return default;
    }

    [Benchmark(Baseline = true)]
    public async Task DapperUnbuffered()
    {
        await foreach (var row in Db.QueryUnbufferedAsync<Row>(Command.CommandText))
            await Accept(row, default);
        Verify();
    }

    [Benchmark]
    public async Task NewPerRow()
    {
        using var reader = await OpenAsync();
        while (await reader.ReadAsync())
        {
            var row = new Row();
            Fill(reader, row);
            await Accept(row, default);
        }
        Verify();
    }

    [Benchmark]
    public async Task NewPerQuery()
    {
        using var reader = await OpenAsync();
        var row = new Row();
        while (await reader.ReadAsync())
        {
            Fill(reader, row);
            await Accept(row, default);
        }
        Verify();
    }
}
