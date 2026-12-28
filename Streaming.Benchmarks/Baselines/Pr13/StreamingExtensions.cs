using System.Data;
using System.Data.Common;

namespace Dapper.Benchmarks.Pr13;

/// <summary>Sequential processing of a single result set.</summary>
public static class StreamingExtensions
{
    /// <summary>Fill a caller-owned row and await each consumer before reading again.</summary>
    /// <remarks>Use a distinct row per active query. Fill must overwrite all fields, including
    /// nulls. Neither delegate may retain the row or reader after it completes.
    /// Intended for input-only commands. Mapping and conversions belong to the caller.</remarks>
    public static async Task ProcessRowsAsync<T>(this DbConnection connection, CommandDefinition command,
        T row, Action<DbDataReader, T> fill, Func<T, CancellationToken, ValueTask> consume) where T : class
    {
        ArgumentNullException.ThrowIfNull(row);
        ArgumentNullException.ThrowIfNull(fill);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        token.ThrowIfCancellationRequested();
        await using var reader = await connection.ExecuteReaderAsync(command,
            CommandBehavior.SequentialAccess | CommandBehavior.SingleResult).ConfigureAwait(false);
        while (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            fill(reader, row);
            await consume(row, token).ConfigureAwait(false);
        }
    }
}
