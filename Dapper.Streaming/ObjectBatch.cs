using System.Data.Common;
using Microsoft.Extensions.ObjectPool;

namespace Dapper;

/// <summary>Keep the DTOs and their array together across queries.</summary>
public sealed class RowBatchPolicy<T> : PooledObjectPolicy<T[]> where T : class, IResettable, new()
{
    private readonly int size;

    /// <summary>Choose the fixed number of rows owned by each pooled batch.</summary>
    public RowBatchPolicy(int size)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(size);
        this.size = size;
    }

    /// <inheritdoc/>
    public override T[] Create()
    {
        var rows = new T[size];
        for (int i = 0; i < size; i++) rows[i] = new T();
        return rows;
    }

    /// <inheritdoc/>
    public override bool Return(T[] obj)
    {
        bool retain = obj.Length == size;
        foreach (var row in obj) retain &= row.TryReset();
        return retain;
    }
}

public static partial class StreamingExtensions
{
    /// <summary>Borrow a whole nonempty array of distinct, preconstructed DTOs from an object pool.</summary>
    public static async Task ProcessObjectBatchesAsync<T>(this DbConnection connection, CommandDefinition command,
        ObjectPool<T[]> pool, Action<DbDataReader, T> fill,
        Func<ReadOnlyMemory<T>, CancellationToken, ValueTask> consume) where T : class
    {
        ArgumentNullException.ThrowIfNull(pool);
        ArgumentNullException.ThrowIfNull(fill);
        ArgumentNullException.ThrowIfNull(consume);
        var token = command.CancellationToken;
        using var reader = await OpenAsync(connection, command).ConfigureAwait(false);
        if (!await NextAsync(reader, token).ConfigureAwait(false)) return;

        var buffer = pool.Get();
        try
        {
            if (buffer.Length == 0) throw new InvalidOperationException("Empty batch from object pool.");
            await ReadBatchesAsync(reader, buffer.Length, token,
                (r, i) => fill(r, buffer[i]),
                (n, ct) => consume(buffer.AsMemory(0, n), ct)).ConfigureAwait(false);
        }
        finally
        {
            pool.Return(buffer);
        }
    }
}
