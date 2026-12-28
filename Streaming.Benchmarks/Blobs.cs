using System.Data.Common;
using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Blobs : Scan
{
    private const int Count = 2_048;
    private const int Limit = 128 * 1024;
    private long expected;

    public sealed class Blob
    {
        public long Id { get; set; }
        public byte[]? Payload { get; set; }
    }

    [GlobalSetup]
    public void Setup()
    {
        Db.Open();
        Db.Execute("create table blobs(Id integer primary key, Payload blob)");
        var random = new Random(42);
        int[] sizes = [-1, 0, 63, 512, 1024, 4096, 8192, 16385];
        using var tx = Db.BeginTransaction();
        for (int i = 1; i <= Count; i++)
        {
            int size = i % 32 == 0 ? 98_304 : sizes[i % sizes.Length];
            byte[]? bytes = size < 0 ? null : new byte[size];
            if (bytes is not null) random.NextBytes(bytes);
            Db.Execute("insert into blobs values(@Id, @Payload)", new Blob { Id = i, Payload = bytes }, tx);
            AddHeader(i, size);
            AddBytes(bytes);
        }
        tx.Commit();
        expected = Sum;
        Seen = 0;
        Sum = 0;
        // SQLite streams a real column when the SELECT includes its rowid (Id).
        Command = new CommandDefinition("select Id, length(Payload), Payload from blobs order by Id");
    }

    private static long Key(DbDataReader r) => r.GetInt64(0);

    private void AddHeader(long id, long size)
    {
        Seen++;
        Sum += id + size;
    }

    private void AddBytes(ReadOnlySpan<byte> bytes)
    {
        foreach (byte b in bytes) Sum += b;
    }

    private ValueTask Accept(long id, ReadOnlyMemory<byte>? bytes, CancellationToken token)
    {
        AddHeader(id, bytes?.Length ?? -1);
        if (bytes.HasValue) AddBytes(bytes.Value.Span);
        return default;
    }

    [Benchmark]
    public async Task DapperUnbuffered()
    {
        await foreach (var row in Db.QueryUnbufferedAsync<Blob>("select Id, Payload from blobs order by Id"))
        {
            AddHeader(row.Id, row.Payload?.Length ?? -1);
            AddBytes(row.Payload);
        }
        Check(Count, expected);
    }

    [Benchmark(Baseline = true)]
    public async Task NewBufferPerBlob()
    {
        using var reader = await OpenAsync();
        while (await reader.ReadAsync())
        {
            var id = Key(reader);
            if (reader.IsDBNull(1))
            {
                await Accept(id, null, default);
                continue;
            }
            byte[] buffer = new byte[reader.GetInt32(1)];
            using var stream = reader.GetStream(2);
            await stream.ReadExactlyAsync(buffer);
            await Accept(id, buffer, default);
        }
        Check(Count, expected);
    }
}
