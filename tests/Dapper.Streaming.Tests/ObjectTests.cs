namespace Dapper.Streaming.Tests;

public abstract class ObjectTests
{
    protected sealed class Item : IResettable
    {
        private long id;
        public long Id
        {
            get => id;
            set => id = value < 0 ? throw new InvalidDataException() : value;
        }
        public long? Amount { get; set; }
        public bool TryReset()
        {
            Id = 0;
            Amount = null;
            return true;
        }
    }

    protected static void Fill(DbDataReader reader, Item item)
    {
        item.Id = reader.GetInt64(0);
        item.Amount = reader.IsDBNull(1) ? null : reader.GetInt64(1);
    }

    protected abstract int ExpectedGets { get; }
    protected abstract Task Run(DbConnection db, CommandDefinition cmd, ObjectPool<Item> pool,
        Func<Item, CancellationToken, ValueTask> accept);

    private const string Query = "select 1 as Id, 9 as Amount union all select 2, null";
    private readonly TrackingObjects<Item> pool = new(ObjectPool.Create<Item>());

    [Fact]
    public async Task ReturnsAfterAwaitAndOverwritesNulls()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        var rows = new List<(long, long?)>();
        await Run(db, new(Query), pool, async (row, _) =>
        {
            await Task.Yield();
            Assert.Equal(1, pool.Active);
            rows.Add((row.Id, row.Amount));
        });
        Assert.Equal(new (long, long?)[] { (1, 9), (2, null) }, rows);
        Assert.Equal(ExpectedGets, pool.Gets);
        Assert.Equal(0, pool.Active);
        Assert.Equal(ConnectionState.Closed, db.State);
    }

    [Fact]
    public async Task EmptyResultAndPreCancellationSkipPool()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        await Run(db, new(Query + " limit 0"), pool, (_, _) => throw new Exception());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Run(db, new(Query, cancellationToken: new(true)), pool, (_, _) => throw new Exception()));
        Assert.Equal(0, pool.Gets);
    }

    [Fact]
    public async Task ReturnsOnFailedMappingAndFailedCallback()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        await Assert.ThrowsAsync<InvalidDataException>(() => Run(db,
            new("select -1 as Id, 5 as Amount"), pool, (_, _) => throw new Exception()));
        Assert.Equal(0, pool.Active);
        await Assert.ThrowsAsync<IOException>(() => Run(db, new(Query), pool,
            async (_, _) => { await Task.Yield(); throw new IOException(); }));
        Assert.Equal(2, pool.Gets);
        Assert.Equal(0, pool.Active);
        Assert.Equal(ConnectionState.Closed, db.State);
    }

    [Fact]
    public async Task StopsBeforeNextRowOnCancellation()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        using var cts = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Run(db, new(Query, cancellationToken: cts.Token), pool, (row, token) =>
            {
                Assert.Equal(1, row.Id);
                Assert.Equal(cts.Token, token);
                cts.Cancel();
                return default;
            }));
        Assert.Equal(0, pool.Active);
        Assert.Equal(ConnectionState.Closed, db.State);
    }
}
