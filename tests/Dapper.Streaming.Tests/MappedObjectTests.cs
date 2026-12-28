namespace Dapper.Streaming.Tests;

public sealed class MappedObjectTests : ObjectTests
{
    protected override int ExpectedGets => 1;

    protected override Task Run(DbConnection db, CommandDefinition cmd, ObjectPool<Item> pool,
        Func<Item, CancellationToken, ValueTask> accept) =>
        db.ProcessMappedObjectAsync(cmd, pool, new PooledRowMap<Item>(), accept);

    [Fact]
    public async Task RebindsReorderedColumnsAndRejectsPartialOrAmbiguousRows()
    {
        var map = new PooledRowMap<Item>();
        var pool = new TrackingObjects<Item>(ObjectPool.Create<Item>());
        using var db = new SqliteConnection("Data Source=:memory:");
        Task Read(string sql) => db.ProcessMappedObjectAsync(new(sql), pool, map, (row, _) =>
        {
            Assert.Equal(3, row.Id);
            Assert.Equal(7, row.Amount);
            return default;
        });
        await Read("select 3 as Id, 7 as Amount");
        await Read("select 7 as amount, 3 as id");
        await Assert.ThrowsAsync<DataException>(() => Read("select 3 as Id"));
        await Assert.ThrowsAsync<DataException>(() => Read("select 3 as Id, 7 as Id"));
        Assert.Equal(2, pool.Gets);
        Assert.Equal(0, pool.Active);
    }
}
