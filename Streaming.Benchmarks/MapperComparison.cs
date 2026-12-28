using BenchmarkDotNet.Attributes;
using Dapper;
using Pr10 = Dapper.Benchmarks.Pr10;
using Pr13 = Dapper.Benchmarks.Pr13;

public class MapperComparison : Numbers
{
    private readonly Pr10.PooledRowMap<Row> expressions = new();
    private readonly PooledRowMap<Row> emitted = new();
    private readonly PooledRowMap<Row> typed = new() { UseTypedGetters = true };
    private readonly Row target = new();

    private ValueTask Accept(Row row, CancellationToken token)
    {
        Add(row.Id, row.Amount);
        return default;
    }

    [Benchmark(Baseline = true)]
    public async Task Pr10Expressions()
    {
        await Pr10.StreamingExtensions.ProcessMappedObjectAsync(Db, Command, Pool, expressions, Accept);
        Verify();
    }

    [Benchmark]
    public async Task ExpressionsDirectReader()
    {
        await Pr10.StreamingExtensions.ProcessDirectAsync(Db, Command, Pool, expressions, Accept);
        Verify();
    }

    [Benchmark]
    public async Task EmittedIL()
    {
        await Db.ProcessMappedObjectAsync(Command, Pool, emitted, Accept);
        Verify();
    }

    [Benchmark]
    public async Task EmittedILTyped()
    {
        await Db.ProcessMappedObjectAsync(Command, Pool, typed, Accept);
        Verify();
    }

    [Benchmark]
    public async Task Pr13Reuse()
    {
        await Pr13.StreamingExtensions.ProcessRowsAsync(Db, Command, target, Fill, Accept);
        Verify();
    }
}

// Fresh map per one-row query. Repeat to measure binding without a 100k-row scan.
public class MapperFirstUse : Numbers
{
    private const int Queries = 64;
    private readonly CommandDefinition single = new("select Id, Amount from items order by Id limit 1");
    private readonly Row target = new();

    private ValueTask Accept(Row row, CancellationToken token)
    {
        Add(row.Id, row.Amount);
        return default;
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Queries)]
    public async Task Pr10Expressions()
    {
        for (int i = 0; i < Queries; i++)
        {
            await Pr10.StreamingExtensions.ProcessMappedObjectAsync(Db, single, Pool, new Pr10.PooledRowMap<Row>(), Accept);
            Check(1, 2);
        }
    }

    [Benchmark(OperationsPerInvoke = Queries)]
    public async Task ExpressionsDirectReader()
    {
        for (int i = 0; i < Queries; i++)
        {
            await Pr10.StreamingExtensions.ProcessDirectAsync(Db, single, Pool, new Pr10.PooledRowMap<Row>(), Accept);
            Check(1, 2);
        }
    }

    [Benchmark(OperationsPerInvoke = Queries)]
    public async Task EmittedIL()
    {
        for (int i = 0; i < Queries; i++)
        {
            await Db.ProcessMappedObjectAsync(single, Pool, new PooledRowMap<Row>(), Accept);
            Check(1, 2);
        }
    }

    [Benchmark(OperationsPerInvoke = Queries)]
    public async Task EmittedILTyped()
    {
        for (int i = 0; i < Queries; i++)
        {
            await Db.ProcessMappedObjectAsync(single, Pool, new PooledRowMap<Row> { UseTypedGetters = true }, Accept);
            Check(1, 2);
        }
    }

    [Benchmark(OperationsPerInvoke = Queries)]
    public async Task Pr13Reuse()
    {
        for (int i = 0; i < Queries; i++)
        {
            await Pr13.StreamingExtensions.ProcessRowsAsync(Db, single, target, Fill, Accept);
            Check(1, 2);
        }
    }
}
