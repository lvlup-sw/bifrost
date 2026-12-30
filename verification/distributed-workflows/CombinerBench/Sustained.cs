using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;
using PostgresDispatchBench;

// Three publishers offer precharged terminal jobs on an absolute time grid.
// A permit stays held through reconciliation. Readers never own the connection.
internal sealed class Sustained(string socket, string policy, int cap, string fault, int rate)
{
    private const int Capacity = 128;
    private const int Reserve = 16;
    // Leave-one-out controls are experimental only. They may never take over a lane.
    private bool Rotating => policy != "r13";
    private bool Persistent => policy is "sweep" or "adaptive" or "no-fill" or "no-reserve" or "compact";
    private bool Reserved => policy is not ("r13" or "no-reserve");
    private readonly SemaphoreSlim ordinary = new(policy is not ("r13" or "no-reserve") ? Capacity - Reserve : Capacity);
    private readonly SemaphoreSlim recovery = new(Reserve);
    private readonly Queue<int>[] queues = [new(), new(), new()];
    private readonly Lock gate = new();
    private readonly TaskCompletionSource finished = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<double> fill = [];
    private readonly List<double> service = [];
    private CompactDrain? compact;
    private int[] buffer = [];
    private NpgsqlConnection db = null!;
    private double[] latency = [];
    private bool owner;
    private int term = 7;
    private long version;
    private int turn;
    private int previous;
    private long start;
    private int completed;
    private int retries;
    private int reconciled;
    private int cuts;
    private int mixed;
    private int urgent;
    private int targetHits;
    private int recoveryDrains;
    private int minTarget;
    private int peak;
    private double outageMs;
    private double firstRepairMs;
    private double lastRepairMs;
    private double maxRepairGapMs;
    private double cutMs;
    private int restoredTurn = -1;
    private long restoredVersion = -1;
    private int repairAtCut;
    private int repairCount;
    private int Seconds => fault == "none" ? 8 : 10;
    private int atCut;
    private int duringOffer;
    private readonly bool sleepToDue = Environment.GetEnvironmentVariable("COMBINER_SLEEP_TO_DUE") == "1";
    private readonly bool roundUp = Environment.GetEnvironmentVariable("COMBINER_ROUND_UP") == "1";
    private readonly int[] timers = new int[3];
    private bool warning;

    private static int Kind(int id) => (id % 16) switch { 0 => 2, 1 => 1, _ => 0 };
    private double Due(int id) => (id - 1) * 1000.0 / rate;
    private double Now => Stopwatch.GetElapsedTime(start).TotalMilliseconds;
    private SemaphoreSlim Permits(int kind) => Reserved && kind == 2 ? recovery : ordinary;

    // A canceled replication wait must withhold the entire unconfirmed window.
    internal static async Task RunAsync(string[] args)
    {
        int Number(int index) => int.Parse(args[index], CultureInfo.InvariantCulture);
        var run = new Sustained(args[0], args[2], Number(3), args[4], Number(1));
        if (args[2] is not ("r13" or "sweep" or "adaptive" or "no-fill" or "no-reserve" or "no-cursor" or "compact")
            || args[4] is not ("none" or "lost" or "ack" or "warning")
            || (args[2].StartsWith("no-", StringComparison.Ordinal) && args[4] != "none"))
        {
            throw new ArgumentException("invalid policy or unsafe fault control");
        }

        try
        {
            await run.OpenAsync(int.Parse((await Console.In.ReadLineAsync())!, CultureInfo.InvariantCulture));
            await run.MeasureAsync();
        }
        catch (InvalidOperationException e) when (args[4] == "warning" && run.warning &&
            e.Message == "unconfirmed PostgreSQL outcome" && run.atCut > 0 && run.atCut == run.completed)
        {
            await Console.Out.WriteLineAsync($"withheld {run.completed} {run.version}");
        }
        finally
        {
            if (run.db != null)
            {
                await run.CloseAsync();
            }
        }
    }

    private async Task OpenAsync(int port)
    {
        db = await WorkflowConnectionScope.OpenRetainedAsync(new NpgsqlConnectionStringBuilder
        {
            Host = socket, Port = port, Username = "probe", Database = "postgres", Pooling = false,
            ApplicationName = "sustained", CommandTimeout = 45,
        }.ConnectionString);
        warning = false;
        db.Notice += (_, e) => warning |= e.Notice.InvariantSeverity == "WARNING";
        if (policy is not ("compact" or "sweep"))
        {
            return;
        }

        compact = new CompactDrain(db);
        await compact.PrepareAsync();
    }

    private async Task CloseAsync()
    {
        if (compact is not null)
        {
            await compact.DisposeAsync();
            compact = null;
        }

        await db.DisposeAsync();
    }

    private async Task<long> ScalarAsync(string sql)
    {
        await using var command = new NpgsqlCommand(sql, db);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    // All policies use the original due time, including time spent waiting for admission.
    private async Task PublishAsync(int kind)
    {
        for (int id = 1; id <= latency.Length; id++)
        {
            if (Kind(id) != kind)
            {
                continue;
            }

            while (Due(id) > Now)
            {
                double remaining = Due(id) - Now;
                timers[kind]++;
                int delay = (int)(roundUp ? Math.Ceiling(remaining) : remaining);
                await Task.Delay(sleepToDue ? Math.Max(1, delay) : 1);
            }

            await Permits(kind).WaitAsync();
            bool elected;
            lock (gate)
            {
                queues[Rotating ? kind : 0].Enqueue(id);
                elected = !owner;
                owner = true;
            }

            if (elected)
            {
                _ = DrainAsync();
            }
        }
    }

    // Only for a registered FIFO of already scheduled, local repair deadlines.
    // With an owner, publication can piggyback on its next snapshot. A single
    // watcher takes over at idle. Both handoffs use the same election lock.
    private int nextRepair = 16;
    private TaskCompletionSource? idle;

    private void CollectDue()
    {
        if (policy != "sweep")
        {
            return;
        }

        double now = Now;
        while (nextRepair <= latency.Length && Due(nextRepair) <= now && recovery.Wait(0))
        {
            queues[2].Enqueue(nextRepair);
            nextRepair += 16;
        }
    }

    private async Task WatchRepairsAsync()
    {
        while (TryScheduleRepairWatch(out var wait))
        {
            if (wait is null)
            {
                _ = DrainAsync();
            }
            else
            {
                await wait;
            }
        }
    }

    private bool TryScheduleRepairWatch(out Task? wait)
    {
        wait = null;
        lock (gate)
        {
            if (nextRepair > latency.Length)
            {
                return false;
            }

            if (owner)
            {
                idle = new(TaskCreationOptions.RunContinuationsAsynchronously);
                wait = idle.Task;
                return true;
            }

            if (Due(nextRepair) > Now)
            {
                timers[2]++;
                wait = Task.Delay(Math.Max(1, (int)Math.Ceiling(Due(nextRepair) - Now)));
                return true;
            }

            CollectDue();
            owner = true;
            return true;
        }
    }

    private void RetireOwner()
    {
        owner = false;
        idle?.TrySetResult();
        idle = null;
    }

    private int Depth()
    {
        lock (gate)
        {
            return queues[0].Count + queues[1].Count + queues[2].Count;
        }
    }

    // Target is a reason to stop waiting, never a reason to leave ready work behind.
    private async ValueTask FillAsync()
    {
        if (policy is "r13" or "no-fill")
        {
            await Lane.PaceAsync(Depth, cap);
            return;
        }

        int target = Math.Clamp(previous * 2, 8, cap);
        minTarget = Math.Min(minTarget, target);
        long began = Stopwatch.GetTimestamp(), changed = began;
        int seen = Depth();
        while (!TryCompleteFillPoll(target, began, ref seen, ref changed))
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        }
    }

    private bool TryCompleteFillPoll(int target, long began, ref int seen, ref long changed)
    {
        lock (gate)
        {
            CollectDue();
            int depth = Depth();
            if (depth >= target)
            {
                targetHits++;
                return true;
            }

            if (HasUrgentQueueHead(Now))
            {
                urgent++;
                return true;
            }

            if (depth != seen)
            {
                seen = depth;
                changed = Stopwatch.GetTimestamp();
            }

            return Stopwatch.GetElapsedTime(changed).TotalMicroseconds >= 50 ||
                Stopwatch.GetElapsedTime(began).TotalMilliseconds >= 1;
        }
    }

    private bool HasUrgentQueueHead(double now)
    {
        for (int i = 0; i < queues.Length; i++)
        {
            double limit = i == 2 ? .25 : 1;
            if (queues[i].TryPeek(out int id) && now - Due(id) >= limit)
            {
                return true;
            }
        }

        return false;
    }

    // Keep selected IDs immutable through confirmation or reconciliation.
    private (int[] Ids, int Next) Select()
    {
        lock (gate)
        {
            CollectDue();
            int next = turn;
            int repairs = Reserved ? Math.Min(queues[2].Count, cap / 8) : 0;
            int normal = queues[0].Count + queues[1].Count;
            int size = Math.Min(cap, normal + queues[2].Count);
            if (compact is null || buffer.Length != size)
            {
                buffer = new int[size];
            }

            var ids = buffer;
            int n = 0;
            while (n < repairs)
            {
                ids[n++] = queues[2].Dequeue();
            }

            while (n < ids.Length && (queues[next].TryDequeue(out int id) ||
                   queues[1 - next].TryDequeue(out id)))
            {
                ids[n++] = id;
                next = Rotating ? 1 - Kind(id) : 0;
            }

            while (n < ids.Length)
            {
                ids[n++] = queues[2].Dequeue();
            }

            if (repairs > 0 && normal > 0)
            {
                mixed++;
                ValidateClassReservation(ids, repairs);
            }

            return (ids, next);
        }
    }

    private static void ValidateClassReservation(int[] ids, int repairs)
    {
        if (ids.Count(i => Kind(i) == 2) < repairs || ids.All(i => Kind(i) == 2))
        {
            throw new InvalidOperationException("class reservation");
        }
    }

    // Local visibility alone cannot authorize publication after a replication warning.
    private async Task ApplyAsync(int[] ids, int next)
    {
        if (policy is "compact" or "sweep")
        {
            await (compact ?? throw new InvalidOperationException("disconnected")).CommitAsync(ids, term, version, next);
        }
        else
        {
            var outcomes = await Lane.FinishAsync(db, ids, term, version: Persistent ? version : null, turn: next);
            if (outcomes.Any(x => x != "accepted"))
            {
                throw new InvalidOperationException("unexpected ordinal");
            }
        }

        if (warning)
        {
            throw new InvalidOperationException("unconfirmed PostgreSQL outcome");
        }
    }

    // Only the driver can fence and promote. A transport error alone grants no authority.
    private async Task FailoverAsync(int[] ids, int next)
    {
        cutMs = Now;
        atCut = completed;
        repairAtCut = repairCount;
        if (fault is "lost" or "warning")
        {
            await Console.Out.WriteLineAsync("disconnect");
            if (await Console.In.ReadLineAsync() != "isolated")
            {
                throw new InvalidOperationException("disconnect failed");
            }

            try
            {
                await ApplyAsync(ids, next);
                throw new InvalidOperationException("unreplicated success");
            }
            catch (NpgsqlException ex) when (ex is not PostgresException)
            {
            }
        }
        else
        {
            await ApplyAsync(ids, next);
            await Console.Out.WriteLineAsync("suppress");
        }

        await CloseAsync();
        int port = int.Parse((await Console.In.ReadLineAsync())!, CultureInfo.InvariantCulture);
        await OpenAsync(port);
        cuts++;
        await ReconcileAfterCutAsync(ids, next);
        if (reconciled == 0)
        {
            retries = ids.Length;
            await ApplyAsync(ids, next);
        }

        outageMs = Now - cutMs;
    }

    private async Task ReconcileAfterCutAsync(int[] ids, int next)
    {
        await using var command = new NpgsqlCommand("""
            SELECT s.term,s.version,s.turn,
              (SELECT count(*) FROM receipt r JOIN job j USING(id,tenant,attempt)
               WHERE id=ANY($1) AND attempt=id+100 AND j.revision=2 AND r.digest=md5(j.payload)),
              (SELECT count(*) FROM receipt) FROM scheduler s
            """, db);
        using var idsColumn = PooledUnnestColumn<int>.CopyFrom((ReadOnlySpan<int>)ids);
        PgParamBuilder.For(command.Parameters).Array(NpgsqlDbType.Integer, idsColumn);
        await using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            throw new InvalidOperationException("missing cursor");
        }

        int present = checked((int)reader.GetInt64(3));
        long versionDelta = present > 0 ? 1 : 0;
        long expectedVersion = Persistent ? version + versionDelta : 0;
        int expectedTurn = present > 0 ? next : turn;
        if ((present != 0 && present != ids.Length) || reader.GetInt64(4) != completed + present ||
            reader.GetInt32(0) != term + 1 ||
            reader.GetInt64(1) != expectedVersion ||
            reader.GetInt32(2) != expectedTurn)
        {
            throw new InvalidOperationException("split cursor or receipt history");
        }

        term = reader.GetInt32(0);
        version = restoredVersion = reader.GetInt64(1);
        turn = restoredTurn = reader.GetInt32(2);
        reconciled = present;
    }

    private async Task DrainAsync()
    {
        try
        {
            while (await DrainBatchAsync())
            {
            }
        }
        catch (Exception error)
        {
            finished.TrySetException(error);
        }
    }

    private async Task<bool> DrainBatchAsync()
    {
        if (TryRetireWhenEmpty())
        {
            return false;
        }

        long began = Stopwatch.GetTimestamp();
        await FillAsync();
        fill.Add(Stopwatch.GetElapsedTime(began).TotalMicroseconds);
        var (ids, next) = Select();
        long sql = Stopwatch.GetTimestamp();
        if (fault != "none" && cuts == 0 && Now >= 1200)
        {
            await FailoverAsync(ids, next);
        }
        else
        {
            await ApplyAsync(ids, next);
        }

        if (Persistent)
        {
            version = service.Count + 1L;
        }

        turn = next;
        previous = ids.Length;
        double end = Now;
        service.Add(Stopwatch.GetElapsedTime(sql).TotalMilliseconds);
        RecordBatchOutcome(ids, end);
        if (completed != latency.Length)
        {
            return true;
        }

        lock (gate)
        {
            RetireOwner();
        }

        finished.SetResult();
        return false;
    }

    private bool TryRetireWhenEmpty()
    {
        lock (gate)
        {
            CollectDue();
            if (Depth() != 0)
            {
                return false;
            }

            RetireOwner();
            return true;
        }
    }

    private void RecordBatchOutcome(int[] ids, double end)
    {
        if (ContainsRepair(ids))
        {
            RecordRepairDrain(end);
        }

        peak = Math.Max(peak, Math.Min(latency.Length, 1 + (int)(end * rate / 1000)) - completed);
        int before = repairCount;
        foreach (int id in ids)
        {
            latency[id - 1] = end - Due(id);
            if (Kind(id) == 2)
            {
                repairCount++;
            }

            if (compact is null)
            {
                Permits(Kind(id)).Release();
            }
        }

        if (compact is not null)
        {
            ReleaseCompactPermits(ids.Length, repairCount - before);
        }

        completed += ids.Length;
        if (end <= 1000 * Seconds)
        {
            duringOffer = completed;
        }
    }

    private static bool ContainsRepair(int[] ids) => ids.Any(id => Kind(id) == 2);

    private void RecordRepairDrain(double end)
    {
        if (cuts > 0 && firstRepairMs == 0)
        {
            firstRepairMs = end - cutMs;
        }

        maxRepairGapMs = Math.Max(maxRepairGapMs, end - lastRepairMs);
        lastRepairMs = end;
        recoveryDrains++;
    }

    private void ReleaseCompactPermits(int batchLength, int repairs)
    {
        if (repairs > 0)
        {
            recovery.Release(repairs);
        }

        if (batchLength > repairs)
        {
            ordinary.Release(batchLength - repairs);
        }
    }

    private static double P(IEnumerable<double> sample, double quantile = .99)
    {
        var values = sample.Order().ToArray();
        return Math.Round(values[(int)Math.Ceiling(quantile * values.Length) - 1], 3);
    }

    private async Task SeedAsync(int size)
    {
        await using var command = new NpgsqlCommand("""
            TRUNCATE job,receipt;
            UPDATE gate SET term=7;
            UPDATE scheduler SET term=7,version=0,turn=0;
            INSERT INTO job SELECT i,CASE i%16 WHEN 0 THEN 2 WHEN 1 THEN 1 ELSE 0 END,
                i+100,1,repeat('x',1024)::bytea FROM generate_series(1,$1) i;
            ANALYZE job
            """.Replace("$1", size.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal), db);
        await command.ExecuteNonQueryAsync();
    }

    // The drainer signals the census independently of the publishers.
    private async Task MeasureAsync()
    {
        await SeedAsync(512);
        for (int i = 0; i < 16; i++)
        {
            await ApplyAsync(Enumerable.Range(i * 32 + 1, 32).ToArray(), Persistent ? 1 : 0);
            if (Persistent)
            {
                version++;
            }
        }

        version = 0;
        previous = minTarget = cap;
        latency = new double[Seconds * rate];
        await SeedAsync(latency.Length);
        const string Wal = "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint";
        long wal = await ScalarAsync(Wal);
        long backend = fault == "none" ? BenchCpu.ProcessCpuNs(db.ProcessID) : 0;
        long cpu = BenchCpu.ProcessCpuNs();
        long allocations = GC.GetTotalAllocatedBytes(true);
        start = Stopwatch.GetTimestamp();
        var producers = Task.WhenAll(PublishAsync(0), PublishAsync(1),
            policy == "sweep" ? WatchRepairsAsync() : PublishAsync(2));
#pragma warning disable VSTHRD003
        await finished.Task.WaitAsync(TimeSpan.FromSeconds(120));
#pragma warning restore VSTHRD003
        await producers;
        double duration = Now;
        allocations = GC.GetTotalAllocatedBytes(true) - allocations;
        cpu = BenchCpu.ProcessCpuNs() - cpu;
        double? backendCpuMs = fault == "none" ? (BenchCpu.ProcessCpuNs(db.ProcessID) - backend) / 1e6 : null;
        wal = await ScalarAsync(Wal) - wal;

        if (completed != latency.Length || latency.Any(x => x < 0) ||
            (fault != "none" && (cuts != 1 || firstRepairMs <= 0 ||
                (fault == "lost" ? retries : reconciled) == 0)) ||
            await ScalarAsync("""
                SELECT count(*) FROM job j JOIN receipt r USING(id,tenant,attempt)
                WHERE revision=2 AND r.digest=md5(j.payload)
                """) != completed || await ScalarAsync("SELECT count(*) FROM receipt") != completed ||
            await ScalarAsync("SELECT version FROM scheduler") != (Persistent ? service.Count : 0) ||
            await ScalarAsync("SELECT turn::bigint FROM scheduler") != (Persistent ? turn : 0) ||
            !(await Lane.FinishAsync(db, [1, completed], term)).SequenceEqual(["replay", "replay"]))
        {
            throw new InvalidOperationException("final census");
        }

        var result = new
        {
            policy, fault, rate, cap, completed, sleepToDue, roundUp, timers = timers.Sum(), recoveryTimers = timers[2],
            durationMs = duration, perSecond = completed * 1000 / duration,
            duringOffer, peak, commits = service.Count, fillUs = P(fill, .5), fillP99Us = P(fill),
            sqlP50Ms = P(service, .5), minTarget, targetHits, urgent, mixed, recoveryDrains,
            p50 = P(latency, .5), p99 = P(latency), p999 = P(latency, .999),
            hotP99 = P(latency.Where((_, i) => Kind(i + 1) == 0)),
            neighborP99 = P(latency.Where((_, i) => Kind(i + 1) == 1)),
            recoveryP99 = P(latency.Where((_, i) => Kind(i + 1) == 2)),
            maxRepairGapMs, version, turn, cuts, cutMs, atCut, outageMs, firstRepairMs,
            retries, reconciled, restoredVersion, restoredTurn, repairAtCut, repairCount, backendCpuMs, clientCpuMs = cpu / 1e6, allocations, wal,
        };
        await Console.Out.WriteLineAsync(JsonSerializer.Serialize(result));
    }
}
