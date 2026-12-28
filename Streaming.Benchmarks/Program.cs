using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.ObjectPool;
using System.Data;
using System.Data.Common;

var summaries = BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly)
    .Run(args.Length == 0 ? ["--filter", "*"] : args).ToArray();
return summaries.Length == 0 || summaries.Any(s => s.HasCriticalValidationErrors ||
    s.Reports.Length == 0 || s.Reports.Any(r => !r.Success || r.ResultStatistics is null)) ? 1 : 0;

[MemoryDiagnoser, MedianColumn]
[SimpleJob(launchCount: 1, warmupCount: 3, iterationCount: 9, invocationCount: 3)]
public abstract class Scan
{
    protected readonly SqliteConnection Db = new("Data Source=:memory:");
    protected CommandDefinition Command;
    protected int Seen;
    protected long Sum;

    protected void Check(int count, long expected)
    {
        if (Seen != count || Sum != expected)
            throw new InvalidDataException($"Got {Seen} rows and checksum {Sum}, expected {count} and {expected}.");
        Seen = 0;
        Sum = 0;
    }

    protected Task<DbDataReader> OpenAsync() =>
        Db.ExecuteReaderAsync(Command, CommandBehavior.SequentialAccess | CommandBehavior.SingleResult);

    [GlobalCleanup]
    public void Close() => Db.Dispose();
}

public sealed class Row : IResettable
{
    public long Id { get; set; }
    public long? Amount { get; set; }

    public bool TryReset()
    {
        Id = default;
        Amount = null;
        return true;
    }
}

public abstract class Numbers : Scan
{
    private const int Count = 100_000;
    protected const int BatchSize = 256;
    protected readonly ObjectPool<Row> Pool = new DefaultObjectPool<Row>(
        new DefaultPooledObjectPolicy<Row>(), maximumRetained: BatchSize);

    [GlobalSetup]
    public void Setup()
    {
        Db.Open();
        Db.Execute("""
            create table items(Id integer primary key, Amount integer);
            with recursive ids(n) as (select 1 union all select n+1 from ids where n < @Count)
            insert into items select n, case when n%2=1 then n end from ids
            """, new { Count });
        Command = new CommandDefinition("select Id, Amount from items order by Id");
    }

    protected static void Fill(DbDataReader reader, Row row)
    {
        row.Id = reader.GetInt64(0);
        row.Amount = reader.IsDBNull(1) ? null : reader.GetInt64(1);
    }

    protected void Add(long id, long? amount)
    {
        Seen++;
        Sum += id + (amount ?? 0);
    }

    protected void Verify() => Check(Count, (long)Count * (Count + 1) / 2 + (long)(Count / 2) * (Count / 2));
}
