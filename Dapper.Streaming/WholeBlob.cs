using System.Data;
using System.Data.Common;

namespace Dapper;

public static partial class StreamingExtensions
{
    // The Int64 column preceding the payload must be its byte length (NULL for SQL NULL).
    // This also works with non-seekable streams that cannot report Length.
    private static int? BlobSize(DbDataReader reader, int ordinal, int limit)
    {
        long? size = reader.IsDBNull(ordinal - 1) ? null : reader.GetInt64(ordinal - 1);
        if (size < 0 || size > limit) throw new InvalidDataException($"Invalid BLOB length {size} (limit {limit}).");
        if (reader.IsDBNull(ordinal) != (size is null))
            throw new DataException("Mismatched BLOB and length nullability.");
        return (int?)size;
    }

    private static async ValueTask ReadBlobAsync<TKey>(DbDataReader reader, int ordinal,
        TKey key, int? size, byte[]? buffer, CancellationToken token,
        Func<TKey, ReadOnlyMemory<byte>?, CancellationToken, ValueTask> consume)
    {
        ReadOnlyMemory<byte>? payload = null;
        if (size is int length)
        {
            using var stream = reader.GetStream(ordinal);
            if (stream.CanSeek && stream.Length != length)
                throw new InvalidDataException("The BLOB does not match its projected length.");
            var destination = buffer.AsMemory(0, length);
            await stream.ReadExactlyAsync(destination, token).ConfigureAwait(false);
            payload = destination;
        }
        await consume(key, payload, token).ConfigureAwait(false);
    }
}
