namespace Dapper.Streaming.Tests;

public abstract class BlobTests : IDisposable
{
    protected readonly SqliteConnection Db = new("Data Source=:memory:");
    private protected readonly TrackingArrays<byte> Pool = new();
    protected const string Query = "select Id, length(Payload), Payload from blobs";
    protected static long Key(DbDataReader reader) => reader.GetInt64(0);

    protected BlobTests()
    {
        Db.Open();
        Db.Execute("""
            create table blobs(Id integer primary key, Payload blob);
            insert into blobs values
                (1, null), (2, x''), (3, x'0102'), (4, x'030405060708090A0B'), (5, x'FF');
            """);
    }

    public void Dispose() => Db.Dispose();

    protected abstract Task Run(CommandDefinition cmd, Func<long, ReadOnlyMemory<byte>?, CancellationToken, ValueTask> consume);

    [Fact]
    public async Task EmptyResultDoesNotRent()
    {
        await Run(new(Query + " where 0"), (_, _, _) => throw new Exception());
        Assert.Equal(0, Pool.Rents);
    }

    [Fact]
    public async Task FailureAfterAwaitReturnsTheArray()
    {
        await Assert.ThrowsAsync<IOException>(() => Run(new(Query + " where Id=4"), async (_, bytes, _) =>
        {
            await Task.Yield();
            Assert.True(bytes.HasValue);
            Assert.Equal(1, Pool.Active);
            throw new IOException();
        }));
        Assert.Equal(0, Pool.Active);
        Assert.Equal(5, Db.ExecuteScalar<int>("select count(*) from blobs"));
    }

    [Fact]
    public async Task CancellationStopsReadingAndReturnsTheArray()
    {
        using var cts = new CancellationTokenSource();
        int calls = 0;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Run(new(Query + " where Id>=4", cancellationToken: cts.Token), (_, _, token) =>
            {
                Assert.Equal(cts.Token, token);
                calls++;
                cts.Cancel();
                return default;
            }));
        Assert.Equal(1, calls);
        Assert.Equal(0, Pool.Active);
    }
}
