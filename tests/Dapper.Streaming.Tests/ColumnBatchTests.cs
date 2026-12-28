namespace Dapper.Streaming.Tests;

public sealed class ColumnBatchTests : BatchTests
{
    private readonly TrackingArrays<long> ids = new();
    private readonly TrackingArrays<long?> amounts = new();
    protected override int Active => ids.Active + amounts.Active;
    protected override int Rents => ids.Rents + amounts.Rents;
    protected override int FullBatchLeases => 2;

    protected override Task Run(DbConnection db, CommandDefinition cmd,
        Func<(long, long?)[], CancellationToken, ValueTask> consume) =>
        db.ProcessColumnBatchesAsync(cmd, Size, ids, amounts, Read, (a, b, ct) =>
        {
            Assert.Equal(a.Length, b.Length);
            return consume(a.ToArray().Zip(b.ToArray()).ToArray(), ct);
        });

    [Fact]
    public async Task FailureRentingSecondColumnReturnsFirst()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        var failing = new TrackingArrays<long?> { FailOnRent = 1 };
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            db.ProcessColumnBatchesAsync(new("select 1, 2"), Size, ids, failing, Read, (_, _, _) => default));
        Assert.Equal(1, ids.Rents);
        Assert.Equal(0, Active);
    }
}
