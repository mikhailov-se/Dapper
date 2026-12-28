namespace Dapper.Streaming.Tests;

public sealed class ValueBatchTests : BatchTests
{
    private readonly TrackingArrays<(long, long?)> arrays = new();
    protected override int Active => arrays.Active;
    protected override int Rents => arrays.Rents;
    protected override int FullBatchLeases => 1;

    protected override Task Run(DbConnection db, CommandDefinition cmd,
        Func<(long, long?)[], CancellationToken, ValueTask> consume) =>
        db.ProcessValueBatchesAsync(cmd, Size, arrays, Read, (batch, ct) => consume(batch.ToArray(), ct));

    [Fact]
    public async Task InvalidSizeFailsBeforeRent()
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            db.ProcessValueBatchesAsync(new("select 1"), 0, arrays, Read, (_, _) => default));
        Assert.Equal(0, Rents);
    }
}
