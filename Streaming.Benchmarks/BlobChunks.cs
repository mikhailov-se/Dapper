using System.Buffers;
using BenchmarkDotNet.Attributes;
using Dapper;

public partial class Blobs
{
    private readonly CommandDefinition chunkQuery = new("select Id, Payload from blobs order by Id");

    private ValueTask AcceptChunk(long id, ReadOnlyMemory<byte>? chunk, CancellationToken token)
    {
        if (chunk is { Length: > 0 })
        {
            Sum += chunk.Value.Length;
            AddBytes(chunk.Value.Span);
        }
        else
        {
            AddHeader(id, chunk.HasValue ? 0 : -1);
        }
        return default;
    }

    [Benchmark]
    public async Task BlobChunks()
    {
        await Db.ProcessBlobChunksAsync(chunkQuery, 1, 8192, ArrayPool<byte>.Shared, Key, AcceptChunk);
        Check(Count, expected);
    }
}
