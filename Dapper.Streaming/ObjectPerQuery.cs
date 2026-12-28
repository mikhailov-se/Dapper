using System.Data.Common;
using Microsoft.Extensions.ObjectPool;

namespace Dapper;

public static partial class StreamingExtensions
{
    /// <summary>Borrow a single DTO for the entire nonempty query.</summary>
    public static async Task ProcessObjectPerQueryAsync<T>(this DbConnection connection, CommandDefinition command,
        ObjectPool<T> pool, Action<DbDataReader, T> fill,
        Func<T, CancellationToken, ValueTask> consume) where T : class
    {
        ArgumentNullException.ThrowIfNull(pool);
        ArgumentNullException.ThrowIfNull(fill);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var reader = await OpenAsync(connection, command).ConfigureAwait(false);
        if (!await NextAsync(reader, token).ConfigureAwait(false)) return;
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
