using System.Buffers;
using System.Data.Common;

namespace Dapper;

public static partial class StreamingExtensions
{
    /// <summary>Rent one array of projected values. Only the used prefix is passed to each callback.</summary>
    public static async Task ProcessValueBatchesAsync<T>(this DbConnection connection, CommandDefinition command,
        int batchSize, ArrayPool<T> arrays, Func<DbDataReader, T> map,
        Func<ReadOnlyMemory<T>, CancellationToken, ValueTask> consume) where T : struct
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentNullException.ThrowIfNull(arrays);
        ArgumentNullException.ThrowIfNull(map);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var reader = await OpenAsync(connection, command).ConfigureAwait(false);
        if (!await NextAsync(reader, token).ConfigureAwait(false)) return;

        var buffer = arrays.Rent(batchSize);
        try
        {
            await ReadBatchesAsync(reader, batchSize, token,
                (r, i) => buffer[i] = map(r),
                (n, ct) => consume(buffer.AsMemory(0, n), ct)).ConfigureAwait(false);
        }
        finally
        {
            arrays.Return(buffer, clearArray: true);
        }
    }
}
