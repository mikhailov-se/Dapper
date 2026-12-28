using System.Data.Common;
using Dapper;
using Microsoft.Data.Sqlite;

using var db = new SqliteConnection("Data Source=:memory:");
db.Open();
const int count = 100_000;
const string sql = "select Id, Amount from items order by Id";
db.Execute("""
    create table items(Id integer primary key, Amount integer);
    with recursive ids(n) as (select 1 union all select n+1 from ids where n < @count)
    insert into items select n, case when n%2=1 then n end from ids
    """, new { count });
var expected = (long)count * (count + 1) / 2 + (long)(count / 2) * (count / 2);
var target = new RowPool();
var command = new CommandDefinition(sql);

static void Fill(DbDataReader reader, Row row)
{
    row.Id = reader.GetInt64(0);
    row.Amount = reader.IsDBNull(1) ? null : reader.GetInt64(1);
}

await db.ProcessRowsAsync(new CommandDefinition(sql + " limit 2"), target, Fill, async (row, _) =>
{
    await Task.Yield();
    if (row.Amount != (row.Id == 1 ? 1L : (long?)null)) throw new Exception("Stale field");
});
foreach (bool failMapping in new[] { true, false })
{
    try
    {
        await db.ProcessRowsAsync(command, target,
            (reader, row) => { if (failMapping) throw new InvalidDataException(); Fill(reader, row); },
            (_, _) => ValueTask.FromException(new InvalidDataException()));
        throw new Exception("Failure swallowed");
    }
    catch (InvalidDataException) { }
}
using var cancellation = new CancellationTokenSource();
try
{
    await db.ProcessRowsAsync(new CommandDefinition(sql, cancellationToken: cancellation.Token),
        target, Fill, (_, token) => { cancellation.Cancel(); token.ThrowIfCancellationRequested(); return default; });
    throw new Exception("Cancellation swallowed");
}
catch (OperationCanceledException) when (cancellation.IsCancellationRequested) { }

await db.ProcessRowsAsync(new CommandDefinition(sql + " limit 0"), target, Fill, (_, _) => throw new Exception("Unexpected row"));
if (target.Returns != 4) throw new Exception("Missing or duplicate return");

async Task Run(int mode)
{
    long sum = 0;
    int seen = 0;
    ValueTask Consume(Row row, CancellationToken token)
    {
        seen++;
        sum += row.Id + (row.Amount ?? 0);
        return default;
    }
    switch (mode)
    {
        case 0:
            await foreach (var row in db.QueryUnbufferedAsync<Row>(sql)) await Consume(row, default);
            break;
        case 1:
            await using (var reader = await db.ExecuteReaderAsync(command,
                System.Data.CommandBehavior.SequentialAccess | System.Data.CommandBehavior.SingleResult))
            {
                while (await reader.ReadAsync())
                {
                    var row = new Row();
                    Fill(reader, row);
                    await Consume(row, default);
                }
            }
            break;
        default:
            await db.ProcessRowsAsync(command, target, Fill, Consume);
            break;
    }
    if (seen != count || sum != expected) throw new Exception($"Invalid result {seen} / {sum}");
}

string[] names = ["Dapper", "TypedNew", "QueryPool"];
var samples = names.Select(_ => new List<(double Time, long Bytes)>()).ToArray();
for (int round = 0; round < 12; round++)
{
    for (int i = 0; i < names.Length; i++)
    {
        int mode = (round + i) % names.Length;
        long before = GC.GetTotalAllocatedBytes(true);
        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        await Run(mode);
        double ms = System.Diagnostics.Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        long bytes = GC.GetTotalAllocatedBytes(true) - before;
        if (round >= 3) samples[mode].Add((ms, bytes));
    }
}
for (int i = 0; i < names.Length; i++)
{
    var times = samples[i].Select(s => s.Time).Order().ToArray();
    var bytes = samples[i].Select(s => s.Bytes).Order().ToArray();
    Console.WriteLine($"{names[i]}: {times[4]:F2} ms, {(double)bytes[4]/count:F3} B/row");
}

sealed class Row
{
    public long Id { get; set; }
    public long? Amount { get; set; }
}

sealed class RowPool : IRowPool<Row>
{
    private Row? available = new();
    public int Returns { get; private set; }

    public Row Rent() => Interlocked.Exchange(ref available, null)
        ?? throw new InvalidOperationException("Outstanding lease");

    public void Return(Row row)
    {
        row.Id = 0;
        row.Amount = null;
        if (Interlocked.CompareExchange(ref available, row, null) != null)
            throw new InvalidOperationException("Duplicate return");
        Returns++;
    }
}
