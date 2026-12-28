using System.Buffers;
using System.Data.Common;

namespace Dapper;

public static partial class StreamingExtensions
{
    /// <summary>Rent a buffer for each nonempty BLOB.</summary>
    /// <remarks>Read the key before the length column. Project the nullable Int64 byte
    /// length immediately before the payload at ordinal. The callback borrows only the
    /// populated prefix until it completes. SQL NULL and empty BLOBs are distinct.</remarks>
    public static async Task ProcessBlobPerRowAsync<TKey>(this DbConnection connection, CommandDefinition command,
        int ordinal, int maxBytes, ArrayPool<byte> pool, Func<DbDataReader, TKey> readKey,
        Func<TKey, ReadOnlyMemory<byte>?, CancellationToken, ValueTask> consume)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ordinal);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        ArgumentNullException.ThrowIfNull(pool);
        ArgumentNullException.ThrowIfNull(readKey);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var reader = await OpenAsync(connection, command).ConfigureAwait(false);
        while (await NextAsync(reader, token).ConfigureAwait(false))
        {
            var key = readKey(reader);
            var size = BlobSize(reader, ordinal, maxBytes);
            var buffer = size is > 0 ? pool.Rent(size.Value) : null;
            try
            {
                await ReadBlobAsync(reader, ordinal, key, size, buffer, token, consume).ConfigureAwait(false);
            }
            finally
            {
                if (buffer is not null) pool.Return(buffer, clearArray: true);
            }
        }
    }
}
