namespace Dapper.Streaming.Tests;

public abstract class WholeBlobTests : BlobTests
{
    protected abstract int ExpectedRents { get; }

    [Fact]
    public async Task DistinguishesNullFromEmptyAndHidesUnusedCapacity()
    {
        int seen = 0;
        byte[]?[] expected = [null, [], [1, 2], [3, 4, 5, 6, 7, 8, 9, 10, 11], [255]];
        await Run(new(Query + " order by Id"), async (key, bytes, _) =>
        {
            await Task.Yield();
            Assert.Equal(seen + 1, key);
            Assert.Equal(expected[seen++], bytes?.ToArray());
            if (bytes is { Length: > 0 }) Assert.Equal(1, Pool.Active);
        });
        Assert.Equal(expected.Length, seen);
        Assert.Equal(ExpectedRents, Pool.Rents);
        Assert.Equal(0, Pool.Active);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(17)]
    public async Task RejectsInvalidSizesBeforeRent(int size)
    {
        await Assert.ThrowsAsync<InvalidDataException>(() => Run(
            new("select Id, @size, Payload from blobs where Id=3", new { size }), (_, _, _) => default));
        Assert.Equal(0, Pool.Rents);
    }

    [Fact]
    public async Task IncorrectProjectionReleasesArray()
    {
        await Assert.ThrowsAsync<InvalidDataException>(() => Run(
            new("select Id, 1, Payload from blobs where Id=3"), (_, _, _) => default));
        Assert.Equal(1, Pool.Rents);
        Assert.Equal(0, Pool.Active);
    }
}
