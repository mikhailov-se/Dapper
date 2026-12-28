using System.Buffers;
using System.Data.Common;

namespace Dapper;

public static partial class StreamingExtensions
{
    /// <summary>Project two columns into separate reusable arrays with matching logical lengths.</summary>
    public static async Task ProcessColumnBatchesAsync<TFirst, TSecond>(this DbConnection connection, CommandDefinition command,
        int batchSize, ArrayPool<TFirst> firstPool, ArrayPool<TSecond> secondPool,
        Func<DbDataReader, (TFirst, TSecond)> map,
        Func<ReadOnlyMemory<TFirst>, ReadOnlyMemory<TSecond>, CancellationToken, ValueTask> consume)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentNullException.ThrowIfNull(firstPool);
        ArgumentNullException.ThrowIfNull(secondPool);
        ArgumentNullException.ThrowIfNull(map);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var reader = await OpenAsync(connection, command).ConfigureAwait(false);
        if (!await NextAsync(reader, token).ConfigureAwait(false)) return;

        var first = firstPool.Rent(batchSize);
        try
        {
            var second = secondPool.Rent(batchSize);
            try
            {
                await ReadBatchesAsync(reader, batchSize, token,
                    (r, i) => (first[i], second[i]) = map(r),
                    (n, ct) => consume(first.AsMemory(0, n), second.AsMemory(0, n), ct)).ConfigureAwait(false);
            }
            finally
            {
                secondPool.Return(second, clearArray: true);
            }
        }
        finally
        {
            firstPool.Return(first, clearArray: true);
        }
    }
}
