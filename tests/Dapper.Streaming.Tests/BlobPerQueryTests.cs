namespace Dapper.Streaming.Tests;

public sealed class BlobPerQueryTests : WholeBlobTests
{
    protected override int ExpectedRents => 2;

    protected override Task Run(CommandDefinition cmd,
        Func<long, ReadOnlyMemory<byte>?, CancellationToken, ValueTask> consume) =>
        Db.ProcessBlobPerQueryAsync(cmd, 2, 16, Pool, Key, consume);

    [Fact]
    public async Task FailedGrowthDoesNotReturnThePreviousArrayTwice()
    {
        var failing = new TrackingArrays<byte> { FailOnRent = 2 };
        await Assert.ThrowsAsync<InvalidOperationException>(() => Db.ProcessBlobPerQueryAsync(
            new(Query + " order by Id"), 2, 16, failing, Key, (_, _, _) => default));
        Assert.Equal(2, failing.Rents);
        Assert.Equal(0, failing.Active);
    }
}
