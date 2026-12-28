using System.Data;
using System.Data.Common;

namespace Dapper.Benchmarks.Pr10;

/// <summary>Process the first result set of an input-only Dapper command.</summary>
/// <remarks>
/// Callbacks run sequentially. Finish all work with borrowed objects, readers and memory
/// before returning. Mappers must overwrite every field, including SQL nulls.
/// Supply pools that grant exclusive access and whose return policies do not throw.
/// </remarks>
public static partial class StreamingExtensions
{
    // Use synchronous disposal for this revision's DbWrappedReader. DisposeAsync only
    // disposes the inner reader, whereas Dispose also disposes the associated command.
    private static Task<DbDataReader> OpenAsync(DbConnection connection, CommandDefinition command)
    {
        ArgumentNullException.ThrowIfNull(connection);
        command.CancellationToken.ThrowIfCancellationRequested();
        return connection.ExecuteReaderAsync(command, CommandBehavior.SequentialAccess | CommandBehavior.SingleResult);
    }

    private static Task<bool> NextAsync(DbDataReader reader, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        return reader.ReadAsync(token);
    }
}
