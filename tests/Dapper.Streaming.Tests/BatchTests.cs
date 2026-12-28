namespace Dapper.Streaming.Tests;

public abstract class BatchTests
{
    protected sealed class Row : IResettable
    {
        public long Id;
        public long? Value;
        public bool TryReset()
        {
            Id = 0;
            Value = null;
            return true;
        }
    }

    protected const int Size = 2;
    private const string Query = "select 1, 7 union all select 2, 8 union all select 3, null";

    protected static (long, long?) Read(DbDataReader r)
    {
        long id = r.GetInt64(0);
        if (id < 0) throw new InvalidDataException();
        return (id, r.IsDBNull(1) ? null : r.GetInt64(1));
    }

    protected static void Fill(DbDataReader r, Row row) => (row.Id, row.Value) = Read(r);

    protected abstract Task Run(DbConnection db, CommandDefinition cmd,
        Func<(long, long?)[], CancellationToken, ValueTask> consume);
    protected abstract int Active { get; }
    protected abstract int Rents { get; }
    protected abstract int FullBatchLeases { get; }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task RespectsLogicalLengthAndReusesBuffers(int count)
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        var rows = new List<(long, long?)[]>();
        await Run(db, new(Query + " limit @count", new { count }), async (batch, _) =>
        {
            await Task.Yield();
            Assert.Equal(FullBatchLeases, Active);
            rows.Add(batch);
        });
        Assert.Equal(count == 2 ? 1 : 2, rows.Count);
        Assert.Equal(new (long, long?)[] { (1, 7), (2, 8) }, rows[0]);
        if (count > 2) Assert.Equal(new (long, long?)[] { (3, null) }, rows[1]);
        Assert.Equal(FullBatchLeases, Rents);
        Assert.Equal(0, Active);
        Assert.Equal(ConnectionState.Closed, db.State);
    }

    [Fact]
    public async Task EmptyResultDoesNotRent()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        await Run(db, new(Query + " limit 0"), (_, _) => throw new Exception());
        Assert.Equal(0, Rents);
    }

    [Fact]
    public async Task ReturnsOnPartialFillOrCallbackFailure()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        await Assert.ThrowsAsync<InvalidDataException>(() => Run(db,
            new("select 1, 1 union all select -1, 2"), (_, _) => throw new Exception()));
        Assert.Equal(0, Active);
        await Assert.ThrowsAsync<IOException>(() => Run(db, new(Query),
            async (_, _) => { await Task.Yield(); throw new IOException(); }));
        Assert.Equal(0, Active);
        Assert.Equal(ConnectionState.Closed, db.State);
    }

    [Fact]
    public async Task CancellationStopsBeforeNextBatch()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        using var cts = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Run(db, new(Query, cancellationToken: cts.Token), (batch, token) =>
            {
                Assert.Equal(Size, batch.Length);
                Assert.Equal(cts.Token, token);
                cts.Cancel();
                return default;
            }));
        Assert.Equal(FullBatchLeases, Rents);
        Assert.Equal(0, Active);
    }
}
