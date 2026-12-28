namespace Dapper.Streaming.Tests;

public sealed class ObjectBatchTests : BatchTests
{
    private readonly TrackingObjects<Row[]> batches = new(new DefaultObjectPool<Row[]>(new RowBatchPolicy<Row>(Size)));
    protected override int Active => batches.Active;
    protected override int Rents => batches.Gets;
    protected override int FullBatchLeases => 1;

    protected override Task Run(DbConnection db, CommandDefinition cmd,
        Func<(long, long?)[], CancellationToken, ValueTask> consume) =>
        db.ProcessObjectBatchesAsync(cmd, batches, Fill, (batch, ct) =>
                consume(batch.ToArray().Select(row => (row.Id, row.Value)).ToArray(), ct));

    [Fact]
    public void PolicyResetsEverySlot()
    {
        var rows = batches.Get();
        Assert.NotSame(rows[0], rows[1]);
        rows[0].Value = 42;
        rows[1].Id = 23;
        batches.Return(rows);
        Assert.All(rows, row =>
        {
            Assert.Equal(0, row.Id);
            Assert.Null(row.Value);
        });
    }
}
