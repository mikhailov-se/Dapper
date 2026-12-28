using System.Buffers;
using System.Data.Common;

namespace Dapper;

public static partial class StreamingExtensions
{
    /// <summary>Stream BLOBs of unknown length using one fixed-size buffer per query.</summary>
    /// <remarks>
    /// Read keys from columns before the BLOB. Each non-null BLOB yields zero or more
    /// nonempty chunks and a final empty slice. A SQL NULL yields a single null.
    /// The slice is valid only until the callback completes.
    /// </remarks>
    public static async Task ProcessBlobChunksAsync<TKey>(this DbConnection connection, CommandDefinition command,
        int ordinal, int chunkSize, ArrayPool<byte> pool, Func<DbDataReader, TKey> readKey,
        Func<TKey, ReadOnlyMemory<byte>?, CancellationToken, ValueTask> consume)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(ordinal);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(chunkSize);
        ArgumentNullException.ThrowIfNull(pool);
        ArgumentNullException.ThrowIfNull(readKey);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var reader = await OpenAsync(connection, command).ConfigureAwait(false);
        byte[]? buffer = null;
        try
        {
            while (await NextAsync(reader, token).ConfigureAwait(false))
            {
                var key = readKey(reader);
                if (reader.IsDBNull(ordinal))
                {
                    await consume(key, null, token).ConfigureAwait(false);
                    continue;
                }

                using var stream = reader.GetStream(ordinal);
                buffer ??= pool.Rent(chunkSize);
                var chunk = buffer.AsMemory(0, chunkSize);
                while (true)
                {
                    token.ThrowIfCancellationRequested();
                    int n = await stream.ReadAsync(chunk, token).ConfigureAwait(false);
                    await consume(key, chunk[..n], token).ConfigureAwait(false);
                    if (n == 0) break;
                }
            }
        }
        finally
        {
            if (buffer is not null) pool.Return(buffer, clearArray: true);
        }
    }
}
