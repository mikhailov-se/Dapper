using System.Data.Common;
using Microsoft.Extensions.ObjectPool;

namespace Dapper;

public static partial class StreamingExtensions
{
    /// <summary>Populate one borrowed DTO with a cached property map.</summary>
    public static async Task ProcessMappedObjectAsync<T>(this DbConnection connection, CommandDefinition command,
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
