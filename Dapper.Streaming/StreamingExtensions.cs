using System.Data;
using System.Data.Common;

namespace Dapper;

/// <summary>Caller-supplied pool. Rent must grant exclusive access until Return.</summary>
public interface IRowPool<T> where T : class
{
    /// <summary>Obtain a non-null object.</summary>
    T Rent();

    /// <summary>Reset or discard even partially populated objects. Must not throw.</summary>
    void Return(T row);
}

/// <summary>Sequential processing of a single result set.</summary>
public static class StreamingExtensions
{
    /// <summary>Rent a row per nonempty query and await each consumer before reading again.</summary>
    /// <remarks>Fill must overwrite all fields, including
    /// nulls. Neither delegate may retain the row or reader after it completes.
    /// Intended for input-only commands. Mapping and conversions belong to the caller.</remarks>
    public static async Task ProcessRowsAsync<T>(this DbConnection connection, CommandDefinition command,
        IRowPool<T> pool, Action<DbDataReader, T> fill, Func<T, CancellationToken, ValueTask> consume) where T : class
    {
        ArgumentNullException.ThrowIfNull(pool);
        ArgumentNullException.ThrowIfNull(fill);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        token.ThrowIfCancellationRequested();
        await using var reader = await connection.ExecuteReaderAsync(command,
            CommandBehavior.SequentialAccess | CommandBehavior.SingleResult).ConfigureAwait(false);
        if (!await reader.ReadAsync(token).ConfigureAwait(false)) return;

        var row = pool.Rent();
        try
        {
            do
            {
                fill(reader, row);
                await consume(row, token).ConfigureAwait(false);
            }
            while (await reader.ReadAsync(token).ConfigureAwait(false));
        }
        finally
        {
            pool.Return(row);
        }
    }
}
