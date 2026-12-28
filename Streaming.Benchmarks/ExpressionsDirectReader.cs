using System.Data.Common;
using Microsoft.Extensions.ObjectPool;

namespace Dapper.Benchmarks.Pr10;

public static partial class StreamingExtensions
{
    // Control for direct reader access. Keep the same loop as the IL path with the PR 10 expression map.
    public static async Task ProcessDirectAsync<T>(this DbConnection connection, CommandDefinition command,
        ObjectPool<T> pool, PooledRowMap<T> map,
        Func<T, CancellationToken, ValueTask> consume) where T : class
    {
        ArgumentNullException.ThrowIfNull(pool);
        ArgumentNullException.ThrowIfNull(map);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var owner = await OpenAsync(connection, command).ConfigureAwait(false);
        // Leave command disposal to Dapper, but avoid forwarding every field access.
        var reader = owner is IWrappedDataReader { Reader: DbDataReader inner } ? inner : owner;
        if (!await NextAsync(reader, token).ConfigureAwait(false)) return;
        var fill = map.Bind(reader);
        var row = pool.Get();
        try
        {
            do
            {
                fill(reader, row);
                await consume(row, token).ConfigureAwait(false);
            }
            while (await NextAsync(reader, token).ConfigureAwait(false));
        }
        finally
        {
            pool.Return(row);
        }
    }
}
