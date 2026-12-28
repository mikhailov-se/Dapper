global using System.Buffers;
global using System.Data;
global using System.Data.Common;
global using Microsoft.Data.Sqlite;
global using Microsoft.Extensions.ObjectPool;
global using Xunit;

namespace Dapper.Streaming.Tests;

internal sealed class TrackingObjects<T>(ObjectPool<T> inner) : ObjectPool<T> where T : class
{
    private readonly HashSet<T> leased = new(ReferenceEqualityComparer.Instance);
    public int Gets { get; private set; }
    public int Active => leased.Count;

    public override T Get()
    {
        var item = inner.Get();
        Assert.True(leased.Add(item), "Simultaneous use of an object");
        Gets++;
        return item;
    }

    public override void Return(T obj)
    {
        Assert.True(leased.Remove(obj), "Object returned twice or to the wrong pool");
        inner.Return(obj);
    }
}

internal sealed class TrackingArrays<T> : ArrayPool<T>
{
    private readonly HashSet<T[]> leased = [];
    public int Rents { get; private set; }
    public int Active => leased.Count;
    public int FailOnRent { get; init; }

    public override T[] Rent(int minimumLength)
    {
        if (++Rents == FailOnRent) throw new InvalidOperationException("Rent failed");
        // Pool buckets can be larger than the requested logical buffer.
        var array = new T[minimumLength + 3];
        leased.Add(array);
        return array;
    }

    public override void Return(T[] array, bool clearArray = false)
    {
        Assert.True(leased.Remove(array), "Array returned twice or to the wrong pool");
        Assert.True(clearArray);
        Array.Clear(array);
    }
}
