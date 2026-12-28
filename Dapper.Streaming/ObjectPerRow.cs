using System.Data.Common;
using Microsoft.Extensions.ObjectPool;

namespace Dapper;

public static partial class StreamingExtensions
{
    /// <summary>Borrow and reset one DTO for each callback.</summary>
    public static async Task ProcessObjectPerRowAsync<T>(this DbConnection connection, CommandDefinition command,
        ObjectPool<T> pool, Action<DbDataReader, T> fill,
        Func<T, CancellationToken, ValueTask> consume) where T : class
    {
        ArgumentNullException.ThrowIfNull(pool);
        ArgumentNullException.ThrowIfNull(fill);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var reader = await OpenAsync(connection, command).ConfigureAwait(false);
        while (await NextAsync(reader, token).ConfigureAwait(false))
        {
            var row = pool.Get();
            try
            {
                fill(reader, row);
                await consume(row, token).ConfigureAwait(false);
            }
            finally
            {
                pool.Return(row);
            }
        }
    }
}
