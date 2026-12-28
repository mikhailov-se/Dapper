namespace Dapper.Streaming.Tests;

public sealed class HybridBatchTests : BatchTests
{
    private readonly TrackingObjects<Row> objects = new(ObjectPool.Create<Row>());
    private readonly TrackingArrays<Row> arrays = new();
    protected override int Active => objects.Active + arrays.Active;
    protected override int Rents => objects.Gets + arrays.Rents;
    protected override int FullBatchLeases => 1 + Size;

    protected override Task Run(DbConnection db, CommandDefinition cmd,
        Func<(long, long?)[], CancellationToken, ValueTask> consume) =>
        db.ProcessHybridBatchesAsync(cmd, Size, arrays, objects, Fill, (batch, ct) =>
                consume(batch.ToArray().Select(row => (row.Id, row.Value)).ToArray(), ct));

    [Fact]
    public async Task ShortResultOnlyBorrowsOneDto()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        await Run(db, new("select 1, 2"), (batch, _) =>
        {
            Assert.Single(batch);
            Assert.Equal(1, objects.Active);
            return default;
        });
        Assert.Equal(1, objects.Gets);
        Assert.Equal(0, Active);
    }

    [Fact]
    public async Task FailedSecondGetReleasesTheFirstDtoAndArray()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        var failing = new FailingPool(objects);
        await Assert.ThrowsAsync<IOException>(() => db.ProcessHybridBatchesAsync(
            new("select 1, 2 union all select 3, 4"), Size, arrays, failing, Fill, (_, _) => default));
        Assert.Equal(1, objects.Gets);
        Assert.Equal(0, Active);
    }

    private sealed class FailingPool(TrackingObjects<Row> pool) : ObjectPool<Row>
    {
        public override Row Get() => pool.Gets == 0 ? pool.Get() : throw new IOException();
        public override void Return(Row obj) => pool.Return(obj);
    }
}
