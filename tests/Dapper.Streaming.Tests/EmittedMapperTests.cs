namespace Dapper.Streaming.Tests;

public sealed class EmittedMapperTests
{
    private sealed class Reading
    {
        public int Id { get; set; }
        public string? Label { get; set; }
        public bool Active { get; set; }
        public double? Score { get; set; }
        public DateOnly Day { get; set; }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReadsTypedAndProviderValuesThenClearsEveryPropertyOnNull(bool typed)
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        const string sql = """
            select 42 as Id, 'sample' as Label, 1 as Active, 2.5 as Score, '2024-02-29' as Day
            union all select null, null, null, null, null
            """;
        var values = new List<(int, string?, bool, double?, DateOnly)>();
        await db.ProcessMappedObjectAsync(new(sql), ObjectPool.Create<Reading>(), new PooledRowMap<Reading> { UseTypedGetters = typed },
            (row, _) =>
            {
                values.Add((row.Id, row.Label, row.Active, row.Score, row.Day));
                return default;
            });

        Assert.Equal(new (int, string?, bool, double?, DateOnly)[]
        {
            (42, "sample", true, 2.5, new DateOnly(2024, 2, 29)),
            (0, null, false, null, default)
        }, values);
    }

    private sealed class Payload
    {
        public Guid Key { get; set; }
        public decimal? Price { get; set; }
        public byte[]? Bytes { get; set; }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LargeStructNullableAndArrayUseTheirActualPropertyTypes(bool typed)
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        const string sql = """
            select '328b72f2-f91d-4dec-9ce9-e625bf3d93b0' as Key, '17.50' as Price, x'0180FF' as Bytes
            union all select null, null, null
            """;
        var rows = 0;
        await db.ProcessMappedObjectAsync(new(sql), ObjectPool.Create<Payload>(),
            new PooledRowMap<Payload> { UseTypedGetters = typed }, (row, _) =>
            {
                if (rows++ == 0)
                {
                    Assert.Equal(Guid.Parse("328b72f2-f91d-4dec-9ce9-e625bf3d93b0"), row.Key);
                    Assert.Equal(17.50m, row.Price);
                    Assert.Equal(new byte[] { 1, 128, 255 }, row.Bytes);
                }
                else
                {
                    Assert.Equal(Guid.Empty, row.Key);
                    Assert.Null(row.Price);
                    Assert.Null(row.Bytes);
                }
                return default;
            });
        Assert.Equal(2, rows);
    }

    private class Item
    {
        public virtual int Id { get; set; }
    }

    private sealed class DerivedItem : Item
    {
        public override int Id { get => base.Id; set => base.Id = value + 1; }
    }

    private sealed class ItemPolicy : PooledObjectPolicy<Item>
    {
        public override Item Create() => new DerivedItem();
        public override bool Return(Item obj) => true;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SameProjectionUsesCurrentReaderAndDispatchesVirtualSetter(bool typed)
    {
        using var db = new SqliteConnection("Data Source=:memory:");
        var pool = ObjectPool.Create<Item>(new ItemPolicy());
        var map = new PooledRowMap<Item> { UseTypedGetters = typed };
        var ids = new List<int>();
        foreach (var id in new[] { 10, 20 })
        {
            await db.ProcessMappedObjectAsync(new("select @id as Id", new { id }), pool, map, (item, _) =>
            {
                ids.Add(item.Id);
                return default;
            });
        }
        Assert.Equal(new[] { 11, 21 }, ids);
    }
}
