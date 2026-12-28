using System.Data.Common;
using BenchmarkDotNet.Attributes;

public partial class Batches : Numbers
{
    private readonly record struct Item(long Id, long? Amount);

    private static Item Map(DbDataReader r) => new(r.GetInt64(0), r.IsDBNull(1) ? null : r.GetInt64(1));

    private ValueTask AcceptItems(ReadOnlyMemory<Item> batch, CancellationToken token)
    {
        foreach (var row in batch.Span) Add(row.Id, row.Amount);
        return default;
    }

    private ValueTask AcceptRows(ReadOnlyMemory<Row> batch, CancellationToken token)
    {
        foreach (var row in batch.Span) Add(row.Id, row.Amount);
        return default;
    }

    [Benchmark(Baseline = true)]
    public async Task NewArrayPerBatch()
    {
        using var reader = await OpenAsync();
        while (await reader.ReadAsync())
        {
            var batch = new Item[BatchSize];
            int n = 0;
            do { batch[n++] = Map(reader); }
            while (n < BatchSize && await reader.ReadAsync());
            await AcceptItems(batch.AsMemory(0, n), default);
            if (n < BatchSize) break;
        }
        Verify();
    }

    [Benchmark]
    public async Task NewArrayPerQuery()
    {
        using var reader = await OpenAsync();
        var batch = new Item[BatchSize];
        int n = 0;
        while (await reader.ReadAsync())
        {
            batch[n++] = Map(reader);
            if (n == BatchSize)
            {
                await AcceptItems(batch, default);
                n = 0;
            }
        }
        if (n != 0) await AcceptItems(batch.AsMemory(0, n), default);
        Verify();
    }

    [Benchmark]
    public async Task NewRowsPerBatch()
    {
        using var reader = await OpenAsync();
        while (await reader.ReadAsync())
        {
            var batch = new Row[BatchSize];
            int n = 0;
            do
            {
                var row = new Row();
                Fill(reader, row);
                batch[n++] = row;
            }
            while (n < BatchSize && await reader.ReadAsync());
            await AcceptRows(batch.AsMemory(0, n), default);
            if (n < BatchSize) break;
        }
        Verify();
    }
}
