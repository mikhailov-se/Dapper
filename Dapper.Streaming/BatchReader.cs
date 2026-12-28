using System.Data.Common;

namespace Dapper;

public static partial class StreamingExtensions
{
    // The caller has already advanced to the first row to avoid renting for an empty result.
    private static async Task ReadBatchesAsync(DbDataReader reader, int size, CancellationToken token,
        Action<DbDataReader, int> fill, Func<int, CancellationToken, ValueTask> consume)
    {
        int used = 0;
        do
        {
            fill(reader, used++);
            if (used == size)
            {
                await consume(used, token).ConfigureAwait(false);
                used = 0;
            }
        }
        while (await NextAsync(reader, token).ConfigureAwait(false));

        if (used != 0) await consume(used, token).ConfigureAwait(false);
    }
}
