namespace Dapper.Streaming.Tests;

public sealed class BlobChunksTests : BlobTests
{
    protected override Task Run(CommandDefinition cmd,
        Func<long, ReadOnlyMemory<byte>?, CancellationToken, ValueTask> consume) =>
        Db.ProcessBlobChunksAsync(cmd, 2, 4, Pool, Key, consume);

    [Fact]
    public async Task DelimitsValuesWithoutLengthAndNeverExposesExtraCapacity()
    {
        var chunks = new List<(long, string?)>();
        await Db.ProcessBlobChunksAsync(new("select Id, Payload from blobs order by Id"), 1, 4, Pool,
            Key, async (key, bytes, _) =>
            {
                await Task.Yield();
                chunks.Add((key, bytes.HasValue ? Convert.ToHexString(bytes.Value.Span) : null));
            });
        Assert.Equal(new (long, string?)[]
        {
            (1, null), (2, ""), (3, "0102"), (3, ""),
            (4, "03040506"), (4, "0708090A"), (4, "0B"), (4, ""),
            (5, "FF"), (5, "")
        }, chunks);
        Assert.Equal(1, Pool.Rents);
        Assert.Equal(0, Pool.Active);
    }

    [Fact]
    public async Task RejectsZeroLengthBuffers()
    {
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            Db.ProcessBlobChunksAsync(new(Query), 2, 0, Pool, Key, (_, _, _) => default));
        Assert.Equal(0, Pool.Rents);
    }
}
