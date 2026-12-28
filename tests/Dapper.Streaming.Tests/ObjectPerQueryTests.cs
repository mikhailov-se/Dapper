namespace Dapper.Streaming.Tests;

public sealed class ObjectPerQueryTests : ObjectTests
{
    protected override int ExpectedGets => 1;

    protected override Task Run(DbConnection db, CommandDefinition cmd, ObjectPool<Item> pool,
        Func<Item, CancellationToken, ValueTask> accept) =>
        db.ProcessObjectPerQueryAsync(cmd, pool, Fill, accept);
}
