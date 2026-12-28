namespace Dapper.Streaming.Tests;

public sealed class ObjectPerRowTests : ObjectTests
{
    protected override int ExpectedGets => 2;

    protected override Task Run(DbConnection db, CommandDefinition cmd, ObjectPool<Item> pool,
        Func<Item, CancellationToken, ValueTask> accept) =>
        db.ProcessObjectPerRowAsync(cmd, pool, Fill, accept);
}
