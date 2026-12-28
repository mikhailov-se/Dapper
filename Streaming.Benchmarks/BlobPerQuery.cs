using System.Buffers;
using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Blobs
{
    [Benchmark]
    public async Task BlobPerQuery()
    {
        await Db.ProcessBlobPerQueryAsync(Command, 2, Limit, ArrayPool<byte>.Shared, Key, Accept);
        Check(Count, expected);
    }
}
