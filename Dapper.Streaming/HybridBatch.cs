using System.Buffers;
using System.Data.Common;
using Microsoft.Extensions.ObjectPool;

namespace Dapper;

public static partial class StreamingExtensions
{
    /// <summary>Rent a reference array once and borrow one DTO per occupied slot on demand.</summary>
    public static async Task ProcessHybridBatchesAsync<T>(this DbConnection connection, CommandDefinition command,
        int batchSize, ArrayPool<T> arrays, ObjectPool<T> objects, Action<DbDataReader, T> fill,
        Func<ReadOnlyMemory<T>, CancellationToken, ValueTask> consume) where T : class
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentNullException.ThrowIfNull(arrays);
        ArgumentNullException.ThrowIfNull(objects);
        ArgumentNullException.ThrowIfNull(fill);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var reader = await OpenAsync(connection, command).ConfigureAwait(false);
        if (!await NextAsync(reader, token).ConfigureAwait(false)) return;

        var buffer = arrays.Rent(batchSize);
        int borrowed = 0;
        try
        {
            await ReadBatchesAsync(reader, batchSize, token, (r, i) =>
            {
                // Do not inspect unused slots. ArrayPool may return dirty memory.
                if (i == borrowed)
                {
                    buffer[i] = objects.Get();
                    borrowed++;
                }
                fill(r, buffer[i]);
            }, (n, ct) => consume(buffer.AsMemory(0, n), ct)).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                for (int i = 0; i < borrowed; i++) objects.Return(buffer[i]);
            }
            finally
            {
                arrays.Return(buffer, clearArray: true);
            }
        }
    }
}
