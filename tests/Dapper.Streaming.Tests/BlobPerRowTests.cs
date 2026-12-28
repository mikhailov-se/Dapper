namespace Dapper.Streaming.Tests;

public sealed class BlobPerRowTests : WholeBlobTests
{
    protected override int ExpectedRents => 3;

    protected override Task Run(CommandDefinition cmd,
        Func<long, ReadOnlyMemory<byte>?, CancellationToken, ValueTask> consume) =>
        Db.ProcessBlobPerRowAsync(cmd, 2, 16, Pool, Key, consume);
}
