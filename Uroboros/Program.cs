// How it works
// 1) Trigger เข้ามา (timer / web listener / internal signal)
// 2) Scheduler ตัดสินใจจาก TaskSpec (RunPolicy/Timeout)
// 3) ถ้ารัน → สร้าง CancellationToken (global stop + per-task timeout)
// 4) เรียก task.ExecuteAsync(ctx, ct)
// 5) await จน Task จบ
// 6) log / release slot / handle coalesce
//
// NOTE: โค้ดนี้เป็น "โครง" ให้ CLI engine (port 8888) รับคำสั่งผ่าน HTTP
// ตามโมเดล: Web(5082) -> CLI(8888) และ WinForms อ่าน DB clone (read-only)

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.NetworkInformation;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using System.Diagnostics;
using Google.Apis.Drive.v3;
using LabImportCli;
using Microsoft.Data.Sqlite;
using Uroboros;
using static Google.Apis.Requests.BatchRequest;
using static Uroboros.AquadatFastCli;

// ==============================
// Scheduler model
// ==============================
#region Scheduler Model
public enum TaskPriority { Low = 0, Normal = 1, High = 2, Critical = 3 }
public enum RunPolicy { Queue, DropIfRunning, CoalesceIfRunning, SkipIfRunning }

public sealed record TaskSpec(
    string Name,
    string Group,
    TaskPriority Priority = TaskPriority.Normal,
    RunPolicy Policy = RunPolicy.Queue,
    TimeSpan? Timeout = null
);

public interface IEngineTask
{
    TaskSpec Spec { get; }
    Task ExecuteAsync(EngineContext ctx, CancellationToken ct);
}

public sealed class EngineContext
{
    public required ILogger Log { get; init; }
    public required IDbService Db { get; init; }
    public required IClock Clock { get; init; }
}

public sealed class RunningTaskInfo
{
    public required Guid Id { get; init; }
    public required string Name { get; init; }
    public required string Group { get; init; }
    public required DateTimeOffset StartedAt { get; init; }
    public required TaskPriority Priority { get; init; }
    public required CancellationTokenSource Cts { get; init; }
}

// ==============================
// Stage gate (ตามแนวคิด partition / clone)
// ==============================

public sealed class StageGate
{
    private int _paused; // 0/1
    public bool IsPaused => Volatile.Read(ref _paused) == 1;

    public StageGate(bool startPaused = false)
    {
        _paused = startPaused ? 1 : 0;
    }

    public void Pause() => Interlocked.Exchange(ref _paused, 1);
    public void Resume() => Interlocked.Exchange(ref _paused, 0);

    // ✅ Resume epoch: TriggerLoop re-seeds every job's NextRunUtc when this changes.
    // kick=true  -> enabled jobs run right away (staggered)  [admin resume]
    // kick=false -> jobs restart a full interval from now     [after sequential start already ran them]
    private long _resumeEpoch;
    private int _lastResumeKick;
    public long ResumeEpoch => Interlocked.Read(ref _resumeEpoch);
    public bool LastResumeKick => Volatile.Read(ref _lastResumeKick) == 1;

    public void Resume(bool kick)
    {
        Volatile.Write(ref _lastResumeKick, kick ? 1 : 0);
        Interlocked.Exchange(ref _paused, 0);
        Interlocked.Increment(ref _resumeEpoch);
    }
}


// ==============================
// Scheduler
// ==============================

public sealed class Scheduler
{
    private readonly EngineContext _ctx;
    private readonly int _maxConcurrency;
    private readonly SemaphoreSlim _sem;
    private readonly Channel<IEngineTask> _inbox;
    private readonly StageGate _gate;

    // NEW: per-task enabled gate
    private readonly Func<string, bool> _isTaskEnabled;

    // NEW: health tracker (optional)
    private readonly TaskHealthTracker? _health;

    private readonly ConcurrentDictionary<string, int> _coalescePending = new(); // name -> 1
    private readonly ConcurrentDictionary<Guid, RunningTaskInfo> _running = new();

    public Scheduler(EngineContext ctx, int maxConcurrency, StageGate gate,
        Func<string, bool>? isTaskEnabled = null,
        TaskHealthTracker? health = null)
    {
        _ctx = ctx;
        _gate = gate;
        _maxConcurrency = Math.Max(1, maxConcurrency);
        _sem = new SemaphoreSlim(_maxConcurrency, _maxConcurrency);
        _isTaskEnabled = isTaskEnabled ?? (_ => true);
        _health = health;

        _inbox = Channel.CreateUnbounded<IEngineTask>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false
        });
    }

    public bool TryEnqueue(IEngineTask task)
    {
        return TryEnqueueCore(task, ignorePauseGate: false);
    }

    public bool TryEnqueueManual(IEngineTask task)
    {
        return TryEnqueueCore(task, ignorePauseGate: true);
    }

    private bool TryEnqueueCore(IEngineTask task, bool ignorePauseGate)
    {
        if (!ignorePauseGate && _gate.IsPaused) return false;

        var spec = task.Spec;

        // NEW: per-task enabled
        if (!_isTaskEnabled(spec.Name))
            return false;

        if (spec.Policy == RunPolicy.CoalesceIfRunning)
        {
            if (IsRunningByName(spec.Name))
            {
                _coalescePending[spec.Name] = 1;
                return true;
            }
        }

        if (spec.Policy == RunPolicy.DropIfRunning)
        {
            if (IsRunningByName(spec.Name)) return false;
        }

        if (spec.Policy == RunPolicy.SkipIfRunning)
        {
            if (IsRunningByName(spec.Name)) return true;
        }

        return _inbox.Writer.TryWrite(task);
    }

    // ==============================
    // RunNowAsync: run one task immediately (ignores pause gate + run policy) and await its outcome.
    // Used by StartupSequencer to run tasks strictly one at a time.
    // ==============================
    public sealed record RunOutcome(string Status, long? DurationMs, string? Error); // ok | fail | timeout | canceled | rejected

    private sealed class TrackedTask : IEngineTask
    {
        public TrackedTask(IEngineTask inner) => Inner = inner;
        public IEngineTask Inner { get; }
        public TaskSpec Spec => Inner.Spec;
        public Task ExecuteAsync(EngineContext ctx, CancellationToken ct) => Inner.ExecuteAsync(ctx, ct);
        public TaskCompletionSource<RunOutcome> Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Guid? RunningId;
    }

    public async Task<RunOutcome> RunNowAsync(IEngineTask task, TimeSpan waitTimeout, CancellationToken ct)
    {
        var name = task.Spec.Name;

        if (!_isTaskEnabled(name))
            return new RunOutcome("rejected", null, "disabled");

        // same task already running (e.g. fired by trigger loop just before pause) -> wait for it instead of overlapping
        var waitDeadline = DateTimeOffset.UtcNow + waitTimeout;
        if (IsRunningByName(name))
        {
            while (IsRunningByName(name))
            {
                if (DateTimeOffset.UtcNow >= waitDeadline)
                    return new RunOutcome("timeout", null, "previous run still in progress");
                await Task.Delay(250, ct).ConfigureAwait(false);
            }
            return new RunOutcome("ok", null, "joined in-flight run");
        }

        var tracked = new TrackedTask(task);
        if (!_inbox.Writer.TryWrite(tracked))
            return new RunOutcome("rejected", null, "inbox closed");

        var finished = await Task.WhenAny(tracked.Done.Task, Task.Delay(waitTimeout, ct)).ConfigureAwait(false);
        if (finished == tracked.Done.Task)
            return await tracked.Done.Task.ConfigureAwait(false);

        // wait timed out (or sequence canceled) -> cancel the run so it doesn't overlap the next task
        if (tracked.RunningId is { } rid) Cancel(rid);
        ct.ThrowIfCancellationRequested();
        return new RunOutcome("timeout", (long)waitTimeout.TotalMilliseconds, $"no result after {(long)waitTimeout.TotalMilliseconds} ms");
    }

    public IReadOnlyCollection<RunningTaskInfo> SnapshotRunning()
        => _running.Values.OrderBy(x => x.StartedAt).ToList();

    public bool Cancel(Guid taskId)
    {
        if (_running.TryGetValue(taskId, out var info))
        {
            info.Cts.Cancel();
            return true;
        }
        return false;
    }

    public bool CancelAll()
    {
        var any = false;
        foreach (var kv in _running)
        {
            kv.Value.Cts.Cancel();
            any = true;
        }
        return any;
    }

    private bool IsRunningByName(string name)
        => _running.Values.Any(x => x.Name.Equals(name, StringComparison.OrdinalIgnoreCase));

    public async Task RunLoopAsync(CancellationToken ct)
    {
        _ctx.Log.Info($"[SCHED] Start, maxConcurrency={_maxConcurrency}");

        while (!ct.IsCancellationRequested)
        {
            IEngineTask task;
            try
            {
                task = await _inbox.Reader.ReadAsync(ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            await _sem.WaitAsync(ct);

            _ = Task.Run(async () =>
            {
                var spec = task.Spec;
                var id = Guid.NewGuid();
                var started = DateTimeOffset.UtcNow;

                using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);

                if (spec.Timeout is { } to)
                    cts.CancelAfter(to);

                var info = new RunningTaskInfo
                {
                    Id = id,
                    Name = spec.Name,
                    Group = spec.Group,
                    StartedAt = started,
                    Priority = spec.Priority,
                    Cts = cts
                };

                _running[id] = info;

                var tracked = task as TrackedTask;
                if (tracked is not null) tracked.RunningId = id;
                RunOutcome? outcome = null;

                long? durMs = null;

                try
                {
                    _ctx.Log.Info($"[TASK] START {spec.Name}");
                    var t0 = Environment.TickCount64;

                    await task.ExecuteAsync(_ctx, cts.Token);

                    durMs = Environment.TickCount64 - t0;
                    _health?.MarkOk(spec.Name, DateTimeOffset.UtcNow, durMs.Value);

                    _ctx.Log.Info($"[TASK] OK    {spec.Name} ({durMs} ms)");
                    outcome = new RunOutcome("ok", durMs, null);
                }
                catch (OperationCanceledException oce)
                {
                    var elapsedMs = (long)(DateTimeOffset.UtcNow - started).TotalMilliseconds;

                    if (ct.IsCancellationRequested)
                    {
                        // engine shutting down -> not a task failure
                        _ctx.Log.Warn($"[TASK] CANCELED {spec.Name} (engine stop)");
                        outcome = new RunOutcome("canceled", elapsedMs, null);
                    }
                    else if (cts.IsCancellationRequested)
                    {
                        // our spec timeout fired, or someone canceled this run (admin / sequencer / DB swap)
                        var timedOut = spec.Timeout is { } to2 && elapsedMs >= (long)to2.TotalMilliseconds - 50;
                        var err = timedOut
                            ? $"timeout after {(long)spec.Timeout!.Value.TotalSeconds} s"
                            : "canceled";
                        _health?.MarkFail(spec.Name, DateTimeOffset.UtcNow, err, elapsedMs);
                        _ctx.Log.Warn($"[TASK] {(timedOut ? "TIMEOUT" : "CANCELED")} {spec.Name} ({elapsedMs} ms)");
                        outcome = new RunOutcome(timedOut ? "timeout" : "canceled", elapsedMs, err);
                    }
                    else
                    {
                        // nobody canceled us -> an inner timeout (e.g. HttpClient.Timeout) leaked out as a cancel
                        var err = $"inner timeout: {oce.Message}";
                        _health?.MarkFail(spec.Name, DateTimeOffset.UtcNow, err, elapsedMs);
                        _ctx.Log.Error(oce, $"[TASK] FAIL {spec.Name}");
                        outcome = new RunOutcome("fail", elapsedMs, err);
                    }
                }
                catch (Exception ex)
                {
                    // keep message short
                    _health?.MarkFail(spec.Name, DateTimeOffset.UtcNow, ex.Message, durMs);
                    _ctx.Log.Error(ex, $"[TASK] FAIL {spec.Name}");
                    outcome = new RunOutcome("fail", (long)(DateTimeOffset.UtcNow - started).TotalMilliseconds, ex.Message);
                }
                finally
                {
                    _running.TryRemove(id, out _);
                    _sem.Release();
                    tracked?.Done.TrySetResult(outcome ?? new RunOutcome("canceled", null, null));

                    // coalesce: run again once after done if pending AND enabled AND not paused
                    if (_coalescePending.TryRemove(spec.Name, out _))
                    {
                        if (!_gate.IsPaused && _isTaskEnabled(spec.Name))
                            _inbox.Writer.TryWrite(task);
                    }
                }
            }, CancellationToken.None);
        }

        _ctx.Log.Info("[SCHED] Stop");
    }
}


// ==============================
// Minimal infra (compile-ready)
// ==============================

public interface ILogger
{
    void Info(string msg);
    void Warn(string msg);
    void Error(Exception ex, string msg);
}

public sealed class ConsoleLogger : ILogger
{
    public void Info(string msg) => Console.WriteLine(msg);
    public void Warn(string msg) => Console.WriteLine(msg);
    public void Error(Exception ex, string msg) => Console.WriteLine($"{msg}\n{ex}");
}

public interface IDbService
{
    Task CheckpointAsync(CancellationToken ct);
    Task CloneSnapshotAsync(CancellationToken ct);
}

public sealed class NullDbService : IDbService
{
    public Task CheckpointAsync(CancellationToken ct) => Task.CompletedTask;
    public Task CloneSnapshotAsync(CancellationToken ct) => Task.CompletedTask;
}

public interface IClock
{
    DateTimeOffset UtcNow { get; }
}

public sealed class SystemClock : IClock
{
    public DateTimeOffset UtcNow => DateTimeOffset.UtcNow;
}

// ==============================
// Task registry (map name -> factory)
// ==============================
public sealed class TaskRegistry
{
    private readonly Dictionary<string, Func<IEngineTask>> _map = new(StringComparer.OrdinalIgnoreCase);

    public void Register(string name, Func<IEngineTask> factory) => _map[name] = factory;

    public bool TryCreate(string name, out IEngineTask task)
    {
        if (_map.TryGetValue(name, out var f))
        {
            task = f();
            return true;
        }
        task = default!;
        return false;
    }

    public IReadOnlyList<string> ListNames() => _map.Keys.OrderBy(x => x).ToList();
}

public sealed class LabImportResult
{
    public int InsertedRows { get; set; }
    public string SourceFile { get; set; } = "";
    public string SheetName { get; set; } = "";
    public string ReportDate { get; set; } = "";
}
#endregion

#region Task

// ==============================
// Demo task
// ==============================
public sealed class DemoTaskA : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "TASK A",
        Group: "DEMO",
        Policy: RunPolicy.CoalesceIfRunning,   // หรือ DropIfRunning
        Timeout: TimeSpan.FromSeconds(10)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        ctx.Log.Info($"[A] tick {ctx.Clock.UtcNow:O}");
        await Task.Delay(200, ct);
    }
}

public sealed class DemoTaskB : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "TASK B",
        Group: "DEMO",
        Policy: RunPolicy.CoalesceIfRunning,
        Timeout: TimeSpan.FromSeconds(10)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        ctx.Log.Info($"[B] tick {ctx.Clock.UtcNow:O}");
        await Task.Delay(200, ct);
    }
}

public sealed class DemoTaskC : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "TASK C",
        Group: "DEMO",
        Policy: RunPolicy.CoalesceIfRunning,
        Timeout: TimeSpan.FromSeconds(10)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        ctx.Log.Info($"[C] tick {ctx.Clock.UtcNow:O}");
        await Task.Delay(200, ct);
    }
}

// ==============================
// RWS#1
// ==============================
public sealed class Rwp1RefreshTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "RWS1.refresh",
        Group: "RWP1",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(25)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var url = "http://172.16.198.28/cgi-bin/ope/allch.cgi?";
        var rows = new List<int> { 0, 1, 3, 26, 27, 0 };
        var types = new List<string> { "value", "value", "value", "value", "value", "unit" };

        var r = await HtmlHookClient.FetchChannelDataAsync(url, rows, types, ct).ConfigureAwait(false);
        if (r == null || r.Count < 6)
            throw new Exception("RWP1 response insufficient.");

        // ตาม VB: index 0..4 เป็น value, index 5 เป็น unit (ของ row 0)
        var p1Text = HtmlHookClient.GetItem2(r, 0);
        var p2Text = HtmlHookClient.GetItem2(r, 1);
        var lvlText = HtmlHookClient.GetItem2(r, 2);
        var sum1Text = HtmlHookClient.GetItem2(r, 3);
        var sum2Text = HtmlHookClient.GetItem2(r, 4);
        var unitText = HtmlHookClient.GetItem2(r, 5); // unit (optional)

        var payload = new List<(string Param, string? ValueText, string? Unit)>();

        // ถ้าอยากเก็บ unit ก็ใส่ unitText ให้กับ flow/sumflow (แล้วแต่ต้องการ)
        HtmlHookClient.AddIfValid(payload, "rwp1_flowp1", p1Text);
        HtmlHookClient.AddIfValid(payload, "rwp1_flowp2", p2Text);
        HtmlHookClient.AddIfValid(payload, "rw_level", lvlText);
        HtmlHookClient.AddIfValid(payload, "rwp1_sumflowp1", sum1Text);
        HtmlHookClient.AddIfValid(payload, "rwp1_sumflowp2", sum2Text);

        if (payload.Count == 0)
            throw new InvalidOperationException("RWP1 payload empty (all values invalid).");

        MetricsDb.UpsertCurrentBatch("RWP1", payload);

        ctx.Log.Info($"[RWP1] saved={payload.Count} " +
                     $"p1='{p1Text}', p2='{p2Text}', lvl='{lvlText}', sum1='{sum1Text}', sum2='{sum2Text}', unit='{unitText}'");
    }
}

// ==============================
// RWS#2
// ==============================
public sealed class Rwp2RefreshTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "RWS2.refresh",
        Group: "RWP2",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(25)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var url = "http://172.17.198.114/cgi-bin/ope/allch.cgi";
        var rows = new List<int> { 0, 1, 16, 17, 0 };
        var types = new List<string> { "value", "value", "value", "value", "unit" };

        var r = await HtmlHookClient.FetchChannelDataAsync(url, rows, types, ct).ConfigureAwait(false);
        if (r == null || r.Count < 5)
            throw new Exception("RWP2 response insufficient.");

        var p3Text = HtmlHookClient.GetItem2(r, 0); // row 0 value
        var p4Text = HtmlHookClient.GetItem2(r, 1); // row 1 value
        var sum3Text = HtmlHookClient.GetItem2(r, 2); // row 16 value
        var sum4Text = HtmlHookClient.GetItem2(r, 3); // row 17 value
        var unitText = HtmlHookClient.GetItem2(r, 4); // row 0 unit (optional)

        var payload = new List<(string Param, string? ValueText, string? Unit)>();

        // ถ้าต้องการเก็บ unit ด้วย ให้ใส่ unitText ไปเลย
        if (!string.IsNullOrWhiteSpace(p3Text)) payload.Add(("rwp2_flowp3", p3Text, unitText));
        if (!string.IsNullOrWhiteSpace(p4Text)) payload.Add(("rwp2_flowp4", p4Text, unitText));
        if (!string.IsNullOrWhiteSpace(sum3Text)) payload.Add(("rwp2_sumflowp3", sum3Text, unitText));
        if (!string.IsNullOrWhiteSpace(sum4Text)) payload.Add(("rwp2_sumflowp4", sum4Text, unitText));

        if (payload.Count == 0)
            throw new InvalidOperationException("RWP2 payload empty (all values invalid/blank).");

        MetricsDb.UpsertCurrentBatch("RWP2", payload);

        ctx.Log.Info($"[RWP2] saved={payload.Count} p3='{p3Text}', p4='{p4Text}', sum3='{sum3Text}', sum4='{sum4Text}', unit='{unitText}'");
    }
}

// ==============================
// CHEM#1
// ==============================

public sealed class Chem1RefreshTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "chem1.refresh",
        Group: "CHEM",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(15)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var url = "http://172.17.198.20/cgi-bin/ope/allch.cgi";
        var rows = new List<int> { 10, 11, 0, 1, 2, 3, 4, 5 };
        var types = new List<string> { "value", "value", "value", "value", "value", "value", "value", "value" };

        var r = await HtmlHookClient
            .FetchChannelDataAsync(url, rows, types, ct)
            .ConfigureAwait(false);

        if (r == null || r.Count < 2)
            throw new Exception("CHEM1 response insufficient.");

        var w1Val = HtmlHookClient.GetItem2(r, 0);
        var w2Val = HtmlHookClient.GetItem2(r, 1);
        var w3Val = HtmlHookClient.GetItem2(r, 2);
        var w4Val = HtmlHookClient.GetItem2(r, 3);
        var w5Val = HtmlHookClient.GetItem2(r, 4);
        var w6Val = HtmlHookClient.GetItem2(r, 5);
        var w7Val = HtmlHookClient.GetItem2(r, 6);
        var w8Val = HtmlHookClient.GetItem2(r, 7);
        var w9Val = HtmlHookClient.GetItem2(r, 8);

        var payload = new List<(string Param, string? ValueText, string? Unit)>();

        HtmlHookClient.AddIfValid(payload, "cl_lineA", w1Val);
        HtmlHookClient.AddIfValid(payload, "cl_lineB", w2Val);
        HtmlHookClient.AddIfValid(payload, "cl_D1", w3Val);
        HtmlHookClient.AddIfValid(payload, "cl_D2", w4Val);
        HtmlHookClient.AddIfValid(payload, "cl_S1", w5Val);
        HtmlHookClient.AddIfValid(payload, "cl_S2", w6Val);
        HtmlHookClient.AddIfValid(payload, "cl_S3", w7Val);
        HtmlHookClient.AddIfValid(payload, "cl_S4", w8Val);

        if (payload.Count == 0)
            throw new InvalidOperationException("CHEM1 payload empty (all values invalid).");

        MetricsDb.UpsertCurrentBatch("CHEM1", payload, DateTimeOffset.UtcNow);
        ctx.Log.Info($"[CHEM1] saved={payload.Count}");
    }
}

// ==============================
// CHEM#2
// ==============================
public sealed class Chem2RefreshTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "chem2.refresh",
        Group: "CHEM",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(15)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var url = "http://172.17.198.21/cgi-bin/ope/allch.cgi";
        var rows = new List<int> { 10, 11, 0, 1, 2, 3, 4, 5 };
        var types = new List<string> { "value", "value", "value", "value", "value", "value", "value", "value" };

        var r = await HtmlHookClient
            .FetchChannelDataAsync(url, rows, types, ct)
            .ConfigureAwait(false);

        if (r == null || r.Count < 2)
            throw new Exception("CHEM2 response insufficient.");

        var w1Val = HtmlHookClient.GetItem2(r, 0);
        var w2Val = HtmlHookClient.GetItem2(r, 1);
        var w3Val = HtmlHookClient.GetItem2(r, 2);
        var w4Val = HtmlHookClient.GetItem2(r, 3);
        var w5Val = HtmlHookClient.GetItem2(r, 4);
        var w6Val = HtmlHookClient.GetItem2(r, 5);
        var w7Val = HtmlHookClient.GetItem2(r, 6);
        var w8Val = HtmlHookClient.GetItem2(r, 7);
        var w9Val = HtmlHookClient.GetItem2(r, 8);

        var payload = new List<(string Param, string? ValueText, string? Unit)>();

        HtmlHookClient.AddIfValid(payload, "cl_lineC", w1Val);
        HtmlHookClient.AddIfValid(payload, "cl_lineD", w2Val);
        HtmlHookClient.AddIfValid(payload, "cl_D1", w3Val);
        HtmlHookClient.AddIfValid(payload, "cl_D2", w4Val);
        HtmlHookClient.AddIfValid(payload, "cl_S1", w5Val);
        HtmlHookClient.AddIfValid(payload, "cl_S2", w6Val);
        HtmlHookClient.AddIfValid(payload, "cl_S3", w7Val);
        HtmlHookClient.AddIfValid(payload, "cl_S4", w8Val);

        if (payload.Count == 0)
            throw new InvalidOperationException("CHEM2 payload empty (all values invalid).");

        MetricsDb.UpsertCurrentBatch("CHEM2", payload, DateTimeOffset.UtcNow);
        ctx.Log.Info($"[CHEM2] saved={payload.Count}");
    }
}

// ==============================
// TPS
// ==============================
public sealed class TpsRefreshTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "TPS.refresh",
        Group: "TPS",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(25)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var url = "http://172.16.198.25/cgi-bin/ope/allch.cgi?";
        var rows = new List<int> { 16, 1, 10, 14 };
        var types = new List<string> { "value", "value", "value", "value" };

        var tps = await HtmlHookClient.FetchChannelDataAsync(url, rows, types, ct).ConfigureAwait(false);
        if (tps == null || tps.Count < 4)
            throw new Exception("TPS response insufficient.");

        var vVal = HtmlHookClient.GetItem2(tps, 0);
        var pVal = HtmlHookClient.GetItem2(tps, 1);
        var lvlVal = HtmlHookClient.GetItem2(tps, 2);
        var sumFlowVal = HtmlHookClient.GetItem2(tps, 3);

        var payload = new List<(string Param, string? ValueText, string? Unit)>();

        HtmlHookClient.AddIfValid(payload, "TR_flow", vVal);
        HtmlHookClient.AddIfValid(payload, "TR_pressure", pVal);
        HtmlHookClient.AddIfValid(payload, "TR_cwt", lvlVal);
        HtmlHookClient.AddIfValid(payload, "TR_sumflow", sumFlowVal);

        if (payload.Count == 0)
            throw new InvalidOperationException("TPS payload empty (all values invalid).");

        // current-only upsert (แทนที่ค่าเดิมเสมอ)
        MetricsDb.UpsertCurrentBatch("TPS", payload, tsUtc: DateTimeOffset.UtcNow);

        ctx.Log.Info($"[TPS] saved={payload.Count} " +
                     $"flow='{vVal}', press='{pVal}', lvl='{lvlVal}', sum='{sumFlowVal}'");
    }
}

// ==============================
// DPS
// ==============================
public sealed class DpsRefreshTask : IEngineTask
    {
        public TaskSpec Spec { get; } = new TaskSpec(
            Name: "DPS.refresh",
            Group: "DPS",
            Priority: TaskPriority.Normal,
            Policy: RunPolicy.DropIfRunning,
            Timeout: TimeSpan.FromSeconds(25)
        );

        public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
        {
            // ========== 1) DPS A/B (172.16.198.26) ==========
            var urlAB = "http://172.16.198.26/cgi-bin/ope/allch.cgi?";
            var rowsAB = new List<int> { 3, 4, 3, 11, 6, 18, 19 };
            var typesAB = new List<string> { "value", "value", "unit", "value", "value", "value", "value" };

            var ab = await HtmlHookClient.FetchChannelDataAsync(urlAB, rowsAB, typesAB, ct).ConfigureAwait(false);
            if (ab == null || ab.Count < 7)
                throw new Exception("DPS A/B response insufficient.");

            // index 3..6 ตาม VB เดิม (row 11,6,18,19)
            var airP1Text = HtmlHookClient.GetItem2(ab, 3); // AirP1
            var airP2Text = HtmlHookClient.GetItem2(ab, 4); // AirP2
            var svFlowText = HtmlHookClient.GetItem2(ab, 5); // SVwater_flow
            var svSumText = HtmlHookClient.GetItem2(ab, 6); // SVwater_sumflow

            // ========== 2) DPS SUM + FlowA/FlowB (172.16.198.24) ==========
            var urlSum = "http://172.16.198.24/cgi-bin/ope/allch.cgi?";

            // Sum = channel 33 + 34 on the recorder page (1-based) = parser rows 32 + 33 (0-based):
            //   "LINE A DPS / Day" + "LINE B DPS / Day", unit 100m3 -> converted to m3.
            // (row 37 used before does not exist: the page has 34 channels, so DPS_sumflow went stale.)
            var rowsSum = new List<int> { 32, 33, 32, 11, 11, 12 };
            var typesSum = new List<string> { "value", "value", "unit", "value", "unit", "value" };

            var sum = await HtmlHookClient.FetchChannelDataAsync(urlSum, rowsSum, typesSum, ct).ConfigureAwait(false);
            if (sum == null || sum.Count < 6)
                throw new Exception("DPS SUM response insufficient.");

            var dayAText = HtmlHookClient.GetItem2(sum, 0); // row 32 value (LINE A DPS / Day)
            var dayBText = HtmlHookClient.GetItem2(sum, 1); // row 33 value (LINE B DPS / Day)
            var dayUnit = HtmlHookClient.GetItem2(sum, 2);  // row 32 unit, e.g. "100m3"
            var flowAText = HtmlHookClient.GetItem2(sum, 3); // row 11 value
            var unitText = HtmlHookClient.GetItem2(sum, 4); // row 11 unit (optional)
            var flowBText = HtmlHookClient.GetItem2(sum, 5); // row 12 value

            string? sumFlowText = null;
            if (TryParseDps(dayAText, out var dayA) && TryParseDps(dayBText, out var dayB))
                sumFlowText = ((dayA + dayB) * VolumeUnitFactor(dayUnit)).ToString("0.###", CultureInfo.InvariantCulture);
            else
                ctx.Log.Warn($"[DPS] sum channels unreadable: A='{dayAText}', B='{dayBText}' — DPS_sumflow not updated");

            // ========== 3) Build payload (string -> metrics_current) ==========
            var payload = new List<(string Param, string? ValueText, string? Unit)>();

            // Flow A/B: ถ้าจะเก็บ unit ด้วย ก็ใส่ unitText (แต่ปกติ unit เดียวกันทั้งคู่)
            if (!string.IsNullOrWhiteSpace(flowAText))
                payload.Add(("DPS_flowA", flowAText, unitText));
            if (!string.IsNullOrWhiteSpace(flowBText))
                payload.Add(("DPS_flowB", flowBText, unitText));

            // Sumflow (unit ไม่จำเป็น)
            if (!string.IsNullOrWhiteSpace(sumFlowText))
                payload.Add(("DPS_sumflow", sumFlowText, null));

            // Air + service water
            if (!string.IsNullOrWhiteSpace(airP1Text))
                payload.Add(("AirP1", airP1Text, null));
            if (!string.IsNullOrWhiteSpace(airP2Text))
                payload.Add(("AirP2", airP2Text, null));
            if (!string.IsNullOrWhiteSpace(svFlowText))
                payload.Add(("SVwater_flow", svFlowText, null));
            if (!string.IsNullOrWhiteSpace(svSumText))
                payload.Add(("SVwater_sumflow", svSumText, null));

            if (payload.Count == 0)
                throw new InvalidOperationException("DPS payload empty (all values invalid).");

            // ✅ current-only upsert (แทนที่ค่าเดิมเสมอ)
            // เวลา TH: ให้ไปแก้/คุมใน MetricsDb.UpsertCurrent* ตามที่คุยกัน (ToOffset(+7))
            MetricsDb.UpsertCurrentBatch("DPS", payload);

            ctx.Log.Info($"[DPS] saved={payload.Count} " +
                         $"A='{flowAText}', B='{flowBText}', SUM='{sumFlowText}', " +
                         $"AirP1='{airP1Text}', AirP2='{airP2Text}', SV='{svFlowText}', SVsum='{svSumText}'");
        }

        private static bool TryParseDps(string? s, out double v)
            => double.TryParse((s ?? "").Replace(",", "").Trim(), NumberStyles.Float, CultureInfo.InvariantCulture, out v)
               && !double.IsNaN(v) && !double.IsInfinity(v);

        /// <summary>"100m3" -> 100, "10m3" -> 10, "m3" or unknown -> 1.</summary>
        internal static double VolumeUnitFactor(string? unit)
        {
            var m = Regex.Match(unit ?? "", @"^\s*(\d+(?:\.\d+)?)\s*m3", RegexOptions.IgnoreCase);
            return m.Success && double.TryParse(m.Groups[1].Value, NumberStyles.Float, CultureInfo.InvariantCulture, out var f) && f > 0 ? f : 1.0;
        }
    }

// ==============================
// Branch
// ==============================
public sealed class BranchDataRefreshTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "Branch.refresh",
        Group: "Branch",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromMinutes(2)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var branches = new[] { "PK", "TP", "RB" };
        var savedCount = await BranchFetchService.FetchBranchesAndSaveAsync(
            branches: branches,
            maxConcurrency: 3,
            ct: ct
        ).ConfigureAwait(false);

        if (savedCount == 0)
            throw new InvalidOperationException($"Branch: no station saved (0/{branches.Length}).");

        ctx.Log.Info($"[BRANCH] OK ({savedCount}/{branches.Length} saved)");
    }
}

// ==============================
// RCV38 Refresh Task
// ==============================

public sealed class Rcv38RefreshTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "rcv38.refresh",
        Group: "RCV",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(30)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var url = "http://172.16.193.162/smartmap/newgraph/rcv_set.php?rtu=RCV38&rtu_f=p";
        var dbPath = System.IO.Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");

        // ✅ สร้างตารางถ้ายังไม่มี (กัน “ยังไม่มี OneValuemetrics”)
        SingleValueDb.Initialize(dbPath);

        var affected = await SingleValueDb.RefreshRcvSeriesAsync(
            url: url,
            dbPath: dbPath,
            source: "rcv38",
            key: "p",
            unit: null,
            ct: ct
        ).ConfigureAwait(false);

        ctx.Log.Info($"[RCV38] OK affected={affected}");
    }
}
// ==============================
// Pressure Trend Curve (PTC) query task
// ==============================
public sealed class PtcQueryOnceTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "ptc.query.once",
        Group: "PTC",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromMinutes(5)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        ctx.Log.Info("[PTC] start");

        {
            // 1) fetch gensvg rel list (in-memory)
            var commonUrl = "http://172.16.193.162/smartmap/station/ptc.php?st=MH";
            var srcList = await Uroboros.PTC.FetchEmbedSrcListAsync(commonUrl, ct).ConfigureAwait(false);

            if (srcList.Count == 0)
                throw new InvalidOperationException("PTC: no gensvg links found (srcList=0).");

            ctx.Log.Info($"[PTC] found={srcList.Count}");

            // 2) ensure DB + table
            var dbPath = Path.Combine(AppContext.BaseDirectory, "data.db");
            Uroboros.PTC.EnsureDbUpperLower(dbPath);

            // 3) loop: extract + save
            int ok = 0, empty = 0, fail = 0;
            const int MaxLeadingFails = 3; // source unreachable (e.g. off-site) -> stop early instead of 18 x 20s timeouts

            foreach (var rel in srcList)
            {
                ct.ThrowIfCancellationRequested();

                var code = Uroboros.PTC.TryGetTypename(rel);
                if (string.IsNullOrWhiteSpace(code))
                {
                    empty++;
                    continue;
                }

                try
                {
                    var map = await Uroboros.PTC.ExtractUpperLowerFromGensvgRelAsync(rel, ct).ConfigureAwait(false);
                    if (map.Count == 0)
                    {
                        ctx.Log.Warn($"[PTC] {code} : no data");
                        empty++;
                        continue;
                    }

                    Uroboros.PTC.SaveUpperLowerToDb(dbPath, code!, map);
                    ctx.Log.Info($"[PTC] {code} : saved rows={map.Count}");
                    ok++;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
                catch (Exception ex)
                {
                    // includes HttpClient timeout (TaskCanceledException without our ct canceled)
                    fail++;
                    ctx.Log.Error(ex, $"[PTC] {code} : FAIL {ex.Message}");

                    if (ok == 0 && empty == 0 && fail >= MaxLeadingFails)
                        throw new InvalidOperationException(
                            $"PTC: source unreachable — first {fail} fetches failed, stopping ({ex.Message})", ex);
                }
            }

            ctx.Log.Info($"[PTC] Summary ok={ok}, empty={empty}, fail={fail}");

            // nothing saved at all -> report fail (e.g. off-site: every gensvg fetch fails)
            if (ok == 0)
                throw new InvalidOperationException($"PTC: nothing saved (ok=0, empty={empty}, fail={fail}).");
        }

        ctx.Log.Info("[PTC] done");
    }
}

// ==============================
// OnlineLab V2 task
// ==============================
public sealed class OnlineLabV2Task : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "onlinelab.query",
        Group: "OnlineLab",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(60)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var dbPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");

        // ✅ ensure DB/tables (WAL + create tables)
        SingleValueDb.Initialize(dbPath);

        // ✅ pure HTTP ingest (no Chrome, no lock)
        await OnlineLabQuery.RefreshSourcesFromHtmlAsync2(
                htmlPath: "dummy",
                ct: ct)
            .ConfigureAwait(false);

        ctx.Log.Info("[OnlineLabV2] OK");
    }
}

// ==============================
// AQUADAT query task
// ==============================
public sealed class AquadatQueryTask : IEngineTask
{
    // ทำเป็น get; set; => ครอบคลุมทั้ง interface แบบ get-only และ get-set
    public TaskSpec Spec { get; set; } = new TaskSpec(
        Name: "Aquadat.refresh",
        Group: "AQUADAT",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        // aquadat2 reads pattern × day (many small calls) → allow more time when AQ2_READ=1
        Timeout: Uroboros.Aquadat2TransReader.Enabled ? TimeSpan.FromMinutes(5) : TimeSpan.FromSeconds(120)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        // stage 0 = Aquadat unreachable -> fail; stage 2 = syncing pending records -> skip this round
        if (Uroboros.StageManager.Current == 0)
            throw new InvalidOperationException("Aquadat unreachable (stage=0).");
        if (Uroboros.StageManager.Current != 1)
        {
            ctx.Log.Info($"[AQUADAT] Skipped: stage={Uroboros.StageManager.Current}");
            return;
        }

        ctx.Log.Info("[AQUADAT] start");

        var dbPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");

        // ensure DB/tables (WAL + create tables)
        AQtable.Initialize(dbPath);

        // 1) clear narrow
        await AQtable.ClearAllNarrowV2Async(dbPath).ConfigureAwait(false);

        // 2) bypass mapping (ตาม VB เดิม)
        var bypassList = new List<Dictionary<string, string>>
        {
            new() { ["configID"]="761",  ["plant"]="MS", ["station"]="TPS" },
            new() { ["configID"]="777",  ["plant"]="MS", ["station"]="TPS" },
            new() { ["configID"]="793",  ["plant"]="MS", ["station"]="TPS" },
            new() { ["configID"]="7984", ["plant"]="MS", ["station"]="TPS" },

            new() { ["configID"]="816", ["plant"]="MS", ["station"]="DPS" },
            new() { ["configID"]="829", ["plant"]="MS", ["station"]="DPS" },
            new() { ["configID"]="842", ["plant"]="MS", ["station"]="DPS" },
            new() { ["configID"]="857", ["plant"]="MS", ["station"]="DPS" },

            new() { ["configID"]="10", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="15", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="20", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="25", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="29", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="46", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="52", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="58", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="63", ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="69", ["plant"]="MS", ["station"]="RWS" },

            // FWS group (ตามเดิม)
            new() { ["configID"]="476", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="486", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="496", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="506", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="516", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="526", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="536", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="546", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="556", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="566", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="576", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="586", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="596", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="606", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="618", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="628", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="638", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="648", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="658", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="668", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="678", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="688", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="698", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="708", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="718", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="728", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="738", ["plant"]="MS", ["station"]="FWS" },
            new() { ["configID"]="748", ["plant"]="MS", ["station"]="FWS" },

            // CDS group
            new() { ["configID"]="81", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="83", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="85", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="95", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="98", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="93", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="96", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="89", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="92", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="8395", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8397", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8399", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="8406", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8408", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8405", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8407", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="8402", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8404", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="109", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="111", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="113", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="115", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="117", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="118", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="119", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="120", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="121", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="4325", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="4326", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="129", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="131", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="133", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="135", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="137", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="139", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="141", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="143", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="145", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="147", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="151", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="154", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="155", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="158", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="157", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="160", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="8409", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8411", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8413", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="8416", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8418", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="8420", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8422", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="8419", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="8421", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="171", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="173", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="175", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="177", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="179", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="181", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="182", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="183", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="184", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="185", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="4327", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="4328", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="192", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="194", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="196", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="198", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="127", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="128", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="190", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="191", ["plant"]="MS", ["station"]="CDS" },

            new() { ["configID"]="190", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="191", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="6972", ["plant"]="MS", ["station"]="CDS" },
            new() { ["configID"]="6973", ["plant"]="MS", ["station"]="CDS" },

            // more RWS
            new() { ["configID"]="1",  ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="2",  ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="39",  ["plant"]="MS", ["station"]="RWS" },
            new() { ["configID"]="40",  ["plant"]="MS", ["station"]="RWS" },
            // QWS (lab)
            new() { ["configID"]="887", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="888", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="889", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="890", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="891", ["plant"]="MS", ["station"]="QWS" },

            // P1..P4 + chlorine
            new() { ["configID"]="996",  ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="999",  ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1002", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1044", ["plant"]="MS", ["station"]="QWS" },

            new() { ["configID"]="1008", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1011", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1014", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1017", ["plant"]="MS", ["station"]="QWS" },

            new() { ["configID"]="1020", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1023", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1026", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1029", ["plant"]="MS", ["station"]="QWS" },

            new() { ["configID"]="1032", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1035", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1038", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1041", ["plant"]="MS", ["station"]="QWS" },

            new() { ["configID"]="1004", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1016", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1028", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1040", ["plant"]="MS", ["station"]="QWS" },

            new() { ["configID"]="1046", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1055", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1064", ["plant"]="MS", ["station"]="QWS" },
            new() { ["configID"]="1067", ["plant"]="MS", ["station"]="QWS" },
        };

        var bypassJsonText = JsonSerializer.Serialize(bypassList, new JsonSerializerOptions
        {
            WriteIndented = true
        });

        var todayDt = DateTime.Today;
        var today = todayDt.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var yesterday = todayDt.AddDays(-1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

        ctx.Log.Info($"Start: {yesterday} END: {today}");

        var aqFast = new AquadatFastQuery();

        var req = new MultiOutputRequest
        {
            BeginDtString = yesterday,
            EndDtString = today,
            RemoveOddHour = false,
            Token = "",
            ForcePlantText = "",
            Mode = RunMode.WriteDbOnly,
            IncludeDateTimeColumn = true,
        };

        req.ExternalJsonByKey["MAIN"] = bypassJsonText;
        req.DbWriteByKey["MAIN"] = true;
        req.DbPathByKey["MAIN"] = dbPath;
        req.DbPrefixByKey["MAIN"] = ""; // narrow_v2

        await aqFast.ProcessMultiAsync(req, ct).ConfigureAwait(false);


        // 3) refresh CDS remarks (station 15, 62) -> clear old remark tables and rewrite.
        //    Source: AQ2_REMARK=1 -> aquadat2 REST (PREM0101TransRemarkList, needs media/aquadat2.ini login);
        //    anything else (default) -> aquadat1 GraphQL get_transaction_remark (same token as the read above).
        //    Parse/DB-write logic is the same for both.
        AquadatRemarkHelper.Initialize(dbPath);

        var remark = new AquadatRemarkHelper(aqFast, dbPath);
        var remarkDateYmd8 = todayDt.ToString("yyyyMMdd", CultureInfo.InvariantCulture);

        if (string.Equals(Environment.GetEnvironmentVariable("AQ2_REMARK"), "1", StringComparison.Ordinal))
        {
            // shared session: one AD login per process, reused by read/remark/write (SOP: AD lockout)
            var remarkSession = await Aquadat2Session.GetSharedAsync(log: ctx.Log.Info, ct: ct).ConfigureAwait(false);
            if (remarkSession is null)
            {
                ctx.Log.Info("[AQUADAT] remark(aq2): aquadat2 login failed — skipped");
            }
            else
            {
                var remarkSummary = await Aquadat2RemarkCollector
                    .FetchCdsRemarksAsync(remarkSession, remarkDateYmd8, plantId: 2, log: ctx.Log.Info, ct: ct)
                    .ConfigureAwait(false);
                var remarkRows = await remark.ReplaceAllAsync(remarkSummary, ct).ConfigureAwait(false);
                ctx.Log.Info($"[AQUADAT] remark(aq2) rows written = {remarkRows}");
            }
        }
        else
        {
            var remarkRows = await remark.RefreshCdsRemarksAsync(remarkDateYmd8, ct).ConfigureAwait(false);
            ctx.Log.Info($"[AQUADAT] remark(aq1) rows written = {remarkRows}");
        }

        // 4) vacuum (optional)
        AQtable.VacuumDb(dbPath);

        ctx.Log.Info("[AQUADAT] OK");
    }
}

// ==============================
// OPERATOR query task (1036 IDs, default 30 min)
// Reads operator_configids.json, fetches from Aquadat, writes to AQ_readings_operator_v1
// ==============================
public sealed class OperatorQueryTask : IEngineTask
{
    public TaskSpec Spec { get; set; } = new TaskSpec(
        Name: "Operator.refresh",
        Group: "AQUADAT",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromMinutes(10)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var dbPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");

        // ✅ check/create AQ_readings_operator_v1 every run (Initialize() is once-per-process and
        //    data.db can be swapped by DB_download) — /api/operator/data reads this table
        try { AQtable.EnsureOperatorTable(dbPath); }
        catch (Exception ex) { ctx.Log.Error(ex, "[OPERATOR] ensure table failed"); }

        // stage 0 = Aquadat unreachable -> fail; stage 2 = syncing pending records -> skip this round
        if (Uroboros.StageManager.Current == 0)
            throw new InvalidOperationException("Aquadat unreachable (stage=0).");
        if (Uroboros.StageManager.Current != 1)
        {
            ctx.Log.Info($"[OPERATOR] Skipped: stage={Uroboros.StageManager.Current}");
            return;
        }

        ctx.Log.Info("[OPERATOR] start");

        AQtable.Initialize(dbPath);

        // Load operator_configids.json
        var jsonPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "operator_configids.json");
        if (!File.Exists(jsonPath))
            throw new FileNotFoundException("operator_configids.json not found", jsonPath);

        var jsonText = await File.ReadAllTextAsync(jsonPath, ct).ConfigureAwait(false);
        var configList = JsonSerializer.Deserialize<List<Dictionary<string, JsonElement>>>(jsonText)
                         ?? new();

        if (configList.Count == 0) { ctx.Log.Info("[OPERATOR] empty config list"); return; }

        // Convert to the dict format ProcessMultiAsync expects
        var bypassList = configList.Select(d => new Dictionary<string, string>
        {
            ["configID"] = d.TryGetValue("configID", out var cid) ? cid.ToString() : "",
            ["plant"]    = d.TryGetValue("plant", out var pl) ? pl.ToString() : "MS",
            ["station"]  = d.TryGetValue("station", out var st) ? st.ToString() : "",
        }).ToList();

        var bypassJsonText = JsonSerializer.Serialize(bypassList);

        var todayDt = DateTime.Today;
        var today = todayDt.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var yesterday = todayDt.AddDays(-1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

        var aqFast = new AquadatFastCli.AquadatFastQuery();
        var req = new AquadatFastCli.MultiOutputRequest
        {
            BeginDtString = yesterday,
            EndDtString = today,
            RemoveOddHour = false,
            Token = "",
            ForcePlantText = "",
            Mode = AquadatFastCli.RunMode.WriteDbOnly,
            IncludeDateTimeColumn = true,
        };

        req.ExternalJsonByKey["MAIN"] = bypassJsonText;
        req.DbWriteByKey["MAIN"] = true;
        req.DbPathByKey["MAIN"] = dbPath;
        req.DbPrefixByKey["MAIN"] = "OPERATOR";

        await aqFast.ProcessMultiAsync(req, ct).ConfigureAwait(false);
        ctx.Log.Info("[OPERATOR] OK");
    }
}

// ==============================
// AQUADAT FWS query task
// ==============================
public sealed class AquadatFwsQueryTask : IEngineTask
{
    public TaskSpec Spec { get; set; } = new TaskSpec(
        Name: "AquadatFWS.refresh",
        Group: "AQUADAT",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: Uroboros.Aquadat2TransReader.Enabled ? TimeSpan.FromMinutes(5) : TimeSpan.FromSeconds(180)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        // stage 0 = Aquadat unreachable -> fail fast (same as Aquadat.refresh / Operator.refresh)
        if (Uroboros.StageManager.Current == 0)
            throw new InvalidOperationException("Aquadat unreachable (stage=0).");

        ctx.Log.Info("[AQUADAT FWS] start");

        var dbPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");
        AQtable.Initialize(dbPath, rebuildViews: false);

        // 1) clear FWS_v2
        await AQtable.ClearAllFwsV2Async(dbPath).ConfigureAwait(false);

        // 2) configIDs ตาม VB เดิม
        int[] fwsConfigIds =
        {
            317, 318, 319, 320, 322, 323,
            327, 328, 329, 330, 332, 333,
            337, 338, 339, 340, 342, 343,
            347, 348, 349, 350, 352, 353,
            357, 358, 359, 360, 362, 363,
            367, 368, 369, 370, 372, 373,
            377, 378, 379, 380, 382, 383,
            387, 388, 389, 390, 392, 393,
            399, 400, 401, 402, 404, 405,
            409, 410, 411, 412, 414, 415,
            419, 420, 421, 422, 424, 425,
            429, 430, 431, 432, 434, 435,
            439, 440, 441, 442, 444, 445,
            449, 450, 451, 452, 454, 455,
            459, 460, 461, 462, 464, 465,
            469, 470, 471, 472, 474, 475,
            479, 480, 482, 484, 485,
            489, 490, 492, 494, 495,
            499, 500, 502, 504, 505,
            509, 510, 512, 514, 515,
            519, 520, 522, 524, 525,
            529, 530, 532, 534, 535,
            539, 540, 542, 544, 545,
            549, 550, 552, 554, 555,
            559, 560, 562, 564, 565,
            569, 570, 572, 574, 575,
            579, 580, 582, 584, 585,
            589, 590, 592, 594, 595,
            599, 600, 602, 604, 605,
            609, 610, 612, 614, 615,
            621, 622, 624, 626, 627,
            631, 632, 634, 636, 637,
            641, 642, 644, 646, 647,
            651, 652, 654, 656, 657,
            661, 662, 664, 666, 667,
            671, 672, 674, 676, 677,
            681, 682, 684, 686, 687,
            691, 692, 694, 696, 697,
            701, 702, 704, 706, 707,
            711, 712, 714, 716, 717,
            721, 722, 724, 726, 727,
            731, 732, 734, 736, 737,
            741, 742, 744, 746, 747,
            751, 752, 754, 756, 757,
            7944, 7945, 7946, 7947, 7948, 7949, 7950, 7951,
            7952, 7953, 7954, 7955, 7956, 7957, 7958, 7959, 7960, 7961,
            7962, 7963, 7964, 7965, 7966, 7967, 7968, 7969, 7970, 7971
        };

        int[] qwsConfigIds = { 1002, 1014, 1026, 1038 };

        // 3) build bypassList
        var bypassList = new List<Dictionary<string, string>>(fwsConfigIds.Length + qwsConfigIds.Length);

        foreach (var cfg in fwsConfigIds)
        {
            bypassList.Add(new Dictionary<string, string>
            {
                ["configID"] = cfg.ToString(CultureInfo.InvariantCulture),
                ["plant"] = "MS",
                ["station"] = "FWS"
            });
        }

        foreach (var cfg in qwsConfigIds)
        {
            bypassList.Add(new Dictionary<string, string>
            {
                ["configID"] = cfg.ToString(CultureInfo.InvariantCulture),
                ["plant"] = "MS",
                ["station"] = "QWS"
            });
        }

        var bypassJsonText = JsonSerializer.Serialize(bypassList, new JsonSerializerOptions { WriteIndented = true });

        var beginStr = DateTime.Today.AddDays(-30).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var endStr = DateTime.Today.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

        var aqFast = new AquadatFastQuery();

        // 4) no Chrome: write DB only (FWS_v2)
        var req = new MultiOutputRequest
        {
            BeginDtString = beginStr,
            EndDtString = endStr,
            RemoveOddHour = false,
            Token = "",
            ForcePlantText = "",
            Mode = RunMode.WriteDbOnly,
            IncludeDateTimeColumn = true,
        };

        req.ExternalJsonByKey["MAIN"] = bypassJsonText;

        req.DbWriteByKey["MAIN"] = true;
        req.DbPathByKey["MAIN"] = dbPath;
        req.DbPrefixByKey["MAIN"] = "FWS"; // << เขียน AQ_readings_FWS_v2

        await aqFast.ProcessMultiAsync(req, ct).ConfigureAwait(false);

        AQtable.VacuumDb(dbPath);

        ctx.Log.Info("[AQUADAT FWS] OK");
    }
}

// ==============================
// DB Upload Task (to Google Drive)
// ==============================
public sealed class DbUploadTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "DB_upload.refresh",
        Group: "DB",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(120)
    );

    private const string DriveFolderId = "1hLIPn9qgjqm4WliNJGsEwmjq78oaXFgm";

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var baseDir = AppContext.BaseDirectory;
        var srcDbPath = Path.Combine(baseDir, "data.db");
        var snapshotPath = Path.Combine(baseDir, "data_ghost.db");

        // 1) validate
        if (!DbUploadModule.ValidateSourceDb(srcDbPath, out var vErr))
            throw new InvalidOperationException($"DB upload: {vErr}");

        // 2) init Drive service (ทำก่อน เพื่อถ้าพังจะจบไว) — throws on failure
        var service = DbUploadModule.GetDriveServiceOrThrow();

        // 3) snapshot + upload (retry 1 รอบทันที)
        var ok = await SnapshotThenUpload_WithOneImmediateRetryAsync(
            ctx, ct, service, srcDbPath, snapshotPath, DriveFolderId).ConfigureAwait(false);

        if (!ok)
            throw new InvalidOperationException("DB upload failed (after retry).");
    }

    private static async Task<bool> SnapshotThenUpload_WithOneImmediateRetryAsync(
        EngineContext ctx,
        CancellationToken ct,
        DriveService service,
        string srcDbPath,
        string snapshotPath,
        string driveFolderId)
    {
        // attempt 1
        if (await TrySnapshotThenUploadOnceAsync(ctx, ct, service, srcDbPath, snapshotPath, driveFolderId).ConfigureAwait(false))
            return true;

        // immediate re-action: attempt 2 (สั้นๆ)
        ctx.Log.Warn("[DB] retry once immediately...");

        // เคลียร์ pool เผื่อมี conn ค้าง (Microsoft.Data.Sqlite)
        try { Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools(); } catch { }

        // backoff สั้นๆ ให้ writer ปล่อย lock
        await Task.Delay(250, ct).ConfigureAwait(false);

        return await TrySnapshotThenUploadOnceAsync(ctx, ct, service, srcDbPath, snapshotPath, driveFolderId).ConfigureAwait(false);
    }

    private static async Task<bool> TrySnapshotThenUploadOnceAsync(
        EngineContext ctx,
        CancellationToken ct,
        DriveService service,
        string srcDbPath,
        string snapshotPath,
        string driveFolderId)
    {
        // A) snapshot
        try
        {
            await DbUploadModule.CreateSnapshotAsync(srcDbPath, snapshotPath, ctx, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex)
        {
            // ถ้าเป็น lock/busy ให้ log แบบ “ชนตอนเขียน” ชัดๆ
            if (IsLikelySqliteBusyOrFileLocked(ex))
                ctx.Log.Warn($"[DB] snapshot busy/locked: {ex.Message}");
            else
                ctx.Log.Error(ex, $"[DB] snapshot error | file={snapshotPath}");

            return false;
        }

        // B) upload
        try
        {
            await DbUploadModule
                .UploadSnapshotAsync(service, snapshotPath, driveFolderId, ctx, ct)
                .ConfigureAwait(false);

            var ts = File.GetLastWriteTime(snapshotPath);
            ctx.Log.Info($"[DB] upload complete | file={Path.GetFileName(snapshotPath)} | localTs={ts:yyyy-MM-dd HH:mm:ss}");
            return true;
        }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex)
        {
            // upload fail: รีแอคชันทันทีจะไปเข้ารอบ retry ของ outer
            ctx.Log.Warn($"[DB] upload error: {ex.Message}");
            return false;
        }
    }

    private static bool IsLikelySqliteBusyOrFileLocked(Exception ex)
    {
        // 1) IOException sharing violation
        if (ex is IOException ioex)
        {
            // HResult 0x20 (sharing violation), 0x21 (lock violation) บ่อยใน Windows
            var hr = ioex.HResult;
            if (hr == unchecked((int)0x80070020) || hr == unchecked((int)0x80070021))
                return true;

            // message heuristic
            var m = ioex.Message ?? "";
            if (m.Contains("being used by another process", StringComparison.OrdinalIgnoreCase) ||
                m.Contains("sharing violation", StringComparison.OrdinalIgnoreCase) ||
                m.Contains("lock violation", StringComparison.OrdinalIgnoreCase))
                return true;
        }

        // 2) SqliteException busy/locked (Microsoft.Data.Sqlite)
        if (ex is Microsoft.Data.Sqlite.SqliteException sx)
        {
            // SQLite primary codes: 5=BUSY, 6=LOCKED
            if (sx.SqliteErrorCode == 5 || sx.SqliteErrorCode == 6)
                return true;
        }

        // 3) inner
        if (ex.InnerException != null)
            return IsLikelySqliteBusyOrFileLocked(ex.InnerException);

        return false;
    }
}


// ==============================
// DB Download Task (from Google Drive)
// ==============================
public sealed class DbDownloadTask : IEngineTask
{
    private readonly StageGate _gate;
    private readonly Scheduler _sched;

    public DbDownloadTask(StageGate gate, Scheduler sched) { _gate = gate; _sched = sched; }

    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "DB_download.refresh",
        Group: "DB",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(120)
    );

    /// <summary>
    /// Why data.db must not be replaced now (null = safe): stage ≠ 1, or stage-0 records not yet synced to Aquadat.
    /// A pending count that cannot be read also blocks (better a stale data.db than lost records).
    /// </summary>
    internal static async Task<string?> BlockReasonAsync(int stage, string dbPath, CancellationToken ct)
    {
        if (stage != 1) return $"stage={stage} (Aquadat offline/syncing, data.db holds the stage-0 buffer)";
        if (!File.Exists(dbPath)) return null;
        try
        {
            var pending = await AQtable.CountPendingAsync(dbPath, ct).ConfigureAwait(false);
            return pending > 0 ? $"{pending} pending stage-0 record(s) not yet synced to Aquadat" : null;
        }
        catch (OperationCanceledException) { throw; }
        catch (Microsoft.Data.Sqlite.SqliteException ex) when (ex.Message.Contains("no such table", StringComparison.OrdinalIgnoreCase))
        {
            return null;   // no buffer table yet → nothing pending
        }
        catch (Exception ex) { return $"cannot count pending records ({ex.Message})"; }
    }

    private const string DriveFolderId = "1hLIPn9qgjqm4WliNJGsEwmjq78oaXFgm";
    private const string RemoteFileName = "data_ghost.db";

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var baseDir = AppContext.BaseDirectory;
        var targetDb = Path.Combine(baseDir, "data.db");
        var backupDb = Path.Combine(baseDir, "data.db.bak");
        var tempDownload = Path.Combine(baseDir, $"{RemoteFileName}.download.tmp");

        // 0) data.db is also the stage-0 buffer (LabVenture → /api/operator/record, synced=0). Replacing it
        //    while Aquadat is offline/syncing or rows are still pending would throw those records away.
        if (await BlockReasonAsync(StageManager.Current, targetDb, ct).ConfigureAwait(false) is { } why0)
        {
            ctx.Log.Warn($"[DB] download skipped — {why0}");
            return;
        }

        // 1) init Drive service — throws on failure
        var service = DbUploadModule.GetDriveServiceOrThrow();

        // 2) download remote file -> temp (throws on failure)
        if (File.Exists(tempDownload))
            File.Delete(tempDownload);

        await DriveSyncCli.DownloadFileFromGoogleDriveAsync(
            service,
            DriveFolderId,
            RemoteFileName,
            tempDownload,
            ct
        ).ConfigureAwait(false);

        ctx.Log.Info($"[DB] download temp complete | file={RemoteFileName}");

        // 3+4) pause scheduler, drain running tasks, clear pools, swap file, restore attributes
        // remember prior state: if the engine was already paused (e.g. sequential start), don't resume it here
        var wasPaused = _gate.IsPaused;
        _gate.Pause();

        // cancel every other running task except this one (CancelAll would cancel ourselves too)
        foreach (var t in _sched.SnapshotRunning())
            if (t.Name != Spec.Name)
                _sched.Cancel(t.Id);

        // drain: wait up to 5s for other tasks to finish — use CancellationToken.None so our own
        // cancellation (from the foreach above potentially propagating) doesn't abort the wait
        var drainDeadline = DateTime.UtcNow.AddSeconds(5);
        while (_sched.SnapshotRunning().Any(t => t.Name != Spec.Name) && DateTime.UtcNow < drainDeadline)
            await Task.Delay(100, CancellationToken.None).ConfigureAwait(false);

        var stillRunning = _sched.SnapshotRunning().Where(t => t.Name != Spec.Name).ToList();
        if (stillRunning.Count > 0)
            ctx.Log.Warn($"[DB] drain timeout — {stillRunning.Count} task(s) still running: {string.Join(", ", stillRunning.Select(t => t.Name))} — proceeding with swap anyway");

        try
        {
            // re-check after the drain: stage or pending rows may have changed during the download
            if (await BlockReasonAsync(StageManager.Current, targetDb, CancellationToken.None).ConfigureAwait(false) is { } why1)
            {
                ctx.Log.Warn($"[DB] swap skipped — {why1}");
                return;   // finally below deletes the temp file and resumes the engine
            }

            // 3) clear SQLite pools (Microsoft.Data.Sqlite)
            try
            {
                Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            }
            catch { }

            // 4) backup + atomic replace
            try
            {
                if (File.Exists(targetDb))
                {
                    try
                    {
                        File.Copy(targetDb, backupDb, true);
                    }
                    catch { }

                    File.Replace(tempDownload, targetDb, backupDb, ignoreMetadataErrors: true);
                }
                else
                {
                    File.Move(tempDownload, targetDb);
                }

                // 5) unset ReadOnly bit that Windows may inherit from temp file (preserve other attributes)
                try
                {
                    var attrs = File.GetAttributes(targetDb);
                    if ((attrs & FileAttributes.ReadOnly) != 0)
                        File.SetAttributes(targetDb, attrs & ~FileAttributes.ReadOnly);
                    ctx.Log.Info($"[DB] post-swap attr={File.GetAttributes(targetDb)}");
                }
                catch (Exception attrEx) { ctx.Log.Warn($"[DB] attr clear failed: {attrEx.Message}"); }

                var ts = File.GetLastWriteTime(targetDb);
                ctx.Log.Info($"[DB] download complete | file=data.db | localTs={ts:yyyy-MM-dd HH:mm:ss}");

                // ✅ new data.db may not have every table (e.g. AQ_readings_operator_v1) -> re-run schema init on it
                try
                {
                    AQtable.ResetInitialization();
                    AQtable.Initialize(targetDb);
                }
                catch (Exception schemaEx) { ctx.Log.Warn($"[DB] post-swap schema init failed: {schemaEx.Message}"); }
            }
            catch (Exception ex)
            {
                ctx.Log.Error(ex, $"[DB] swap error: {ex.Message}");
                throw;
            }
            finally
            {
                try
                {
                    if (File.Exists(tempDownload))
                        File.Delete(tempDownload);
                }
                catch { }
            }
        }
        finally
        {
            if (!wasPaused) _gate.Resume();
        }
    }
}

// ==============================
// MDB Upload Task (to Google Drive) — NO chromelock (FULL REWRITE)
// ==============================
public sealed class MdbUploadTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "MDB_upload.refresh",
        Group: "MDB",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(120)
    );

    private const string DriveFolderId = "1hLIPn9qgjqm4WliNJGsEwmjq78oaXFgm";
    private const string DriveRemoteChemFileName = "chem.db";

    private const string ConfigFolderName = "config_";
    private const string ConfigFileName = "config.ini";

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var startupPath = AppContext.BaseDirectory;

        var configRel = Path.Combine(ConfigFolderName, ConfigFileName);
        var configPath = Path.Combine(startupPath, configRel);

        var mediaDir = Path.Combine(startupPath, MdbReaderSafe.MediaFolderName);
        var mdbPath = Path.Combine(mediaDir, MdbReaderSafe.MediaMdbName);
        var chemDbPath = MdbReaderSafe.ResolveActiveChemDbPath(startupPath);

        // =========================
        // STEP 1) Sync src -> media\data.mdb
        // =========================
        // throws on sync exception
        var st = MdbReaderSafe.SyncMdbToMediaAtStartup(startupPath, configRel, out var syncMsg);

        if (st == MdbReaderSafe.MdbSyncStatus.UpToDate)
        {
            ctx.Log.Info($"✅ Up-to-date: skip upload ({syncMsg})");
            return;
        }

        if (st != MdbReaderSafe.MdbSyncStatus.Synced)
            throw new InvalidOperationException($"MDB sync error: {syncMsg ?? "(no message)"} | cfg={configPath}");

        // =========================
        // STEP 1.5) Validate media\data.mdb exists
        // =========================
        if (!Directory.Exists(mediaDir))
            throw new DirectoryNotFoundException($"MDB media folder missing ({mediaDir})");
        if (!File.Exists(mdbPath))
            throw new FileNotFoundException("MDB file missing after sync", mdbPath);

        // =========================
        // STEP 2) Convert media\data.mdb -> media\chem.db  (atomic replace + retry) — throws on failure
        // =========================
        ctx.Log.Info($"[MDB] Convert start: {mdbPath} -> {chemDbPath}");
        MdbReaderSafe.ConvertMediaMdbToChemDb(startupPath, ctx, ct);
        ctx.Log.Info($"[MDB] Convert done: {chemDbPath}");

        chemDbPath = MdbReaderSafe.ResolveActiveChemDbPath(startupPath);

        if (!File.Exists(chemDbPath))
            throw new FileNotFoundException("Convert done but active chem db not found", chemDbPath);

        // =========================
        // STEP 3) init Drive service — throws on failure
        // =========================
        var service = GoogleDriveHelper.GetDriveServiceOrThrow();

        // =========================
        // STEP 4) upload chem.db
        // =========================
        try
        {
            var fiChem = new FileInfo(chemDbPath);
            var sizeMbChem = fiChem.Length / 1024.0 / 1024.0;

            ctx.Log.Info($"[DRIVE] Upload source: {chemDbPath}");
            ctx.Log.Info($"[DRIVE] Remote name: {DriveRemoteChemFileName}");

            var upload = await DriveSyncCli
                .UploadFileToSpecificFolderAsNameAsync(service, chemDbPath, DriveFolderId, DriveRemoteChemFileName, ct)
                .ConfigureAwait(false);

            ctx.Log.Info(
                upload.UpdatedExisting
                    ? $"[DRIVE] Updated existing Drive file: {upload.RemoteFileName}"
                    : $"[DRIVE] Created new Drive file: {upload.RemoteFileName}");

            ctx.Log.Info($"⬆️ Upload done: {upload.RemoteFileName} ({sizeMbChem:F2} MB) @ {DateTime.Now:yyyy-MM-dd HH:mm:ss}");
        }
        catch (Google.GoogleApiException ex)
        {
            ctx.Log.Error(ex, $"🚨 Google API Error: {ex.Message}");
            throw;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ctx.Log.Error(ex, $"❌ Upload chem.db error: {ex.Message}");
            throw;
        }
    }
}

// ==============================
// MDB download Task (from Google Drive) — NO chromelock (FULL REWRITE)
// ==============================
public sealed class MdbDownloadTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "MDB_download.refresh",
        Group: "MDB",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromSeconds(180)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var r = await ChemDownloadModule.RunAsync(ctx, ct).ConfigureAwait(false);

        if (!r.Ok)
            throw new InvalidOperationException(r.Message);

        ctx.Log.Info(r.Message);
    }
}

public sealed class LabImportTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "LAB.import.daily",
        Group: "LAB",
        Priority: TaskPriority.Normal,
        Policy: RunPolicy.DropIfRunning,
        Timeout: TimeSpan.FromMinutes(5)
    );

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var baseDir = AppContext.BaseDirectory;

        var reportDate = DateTime.Today.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

        ctx.Log.Info($"[LAB] start import reportDate={reportDate}");

        var result = await Task.Run(
            () => LabImportCli.DailyLabImporter.ImportDaily(reportDate, baseDir),
            ct
        ).ConfigureAwait(false);

        ctx.Log.Info($"[LAB] OK inserted={result.RowsWritten}, file='{result.ExcelPath}'");
    }
}
#endregion

#region AQUADAT PING TASK

// ==============================
// Aquadat.ping — pings Aquadat every 60s, manages stage & IotRoom registration
// ==============================
public sealed class AquadatPingTask : IEngineTask
{
    public TaskSpec Spec { get; } = new TaskSpec(
        Name: "Aquadat.ping",
        Group: "AQUADAT",
        Priority: TaskPriority.High,
        Policy: RunPolicy.SkipIfRunning,
        Timeout: TimeSpan.FromSeconds(15)
    );

    // IotRoom state
    private static string? _iotKey = null;
    private static readonly object _keyLock = new();
    private static readonly HttpClient _http = new() { Timeout = TimeSpan.FromSeconds(6) };

    // BellBeast base (can override via env BELLBEAST_URL)
    // BellBeast runs plain HTTP on port 443 (Kestrel Url = "http://*:443")
    private static readonly string BellBeastBase =
        Environment.GetEnvironmentVariable("BELLBEAST_URL") ?? "http://localhost:443";

    // Aquadat ping endpoint — just the login/health URL
    private static readonly string AquadatPingUrl =
        Environment.GetEnvironmentVariable("AQUADAT_PING_URL") ?? "http://aquadat.mwa.co.th:12007/api/aquaDATService/Enroll";

    public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        bool reachable = false;

        // 1) Ping Aquadat
        try
        {
            using var req = new HttpRequestMessage(HttpMethod.Post, AquadatPingUrl);
            req.Content = new StringContent("{}", System.Text.Encoding.UTF8, "application/json");
            using var resp = await _http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
            reachable = (int)resp.StatusCode < 500;
        }
        catch { reachable = false; }

        sw.Stop();
        var pingMs = (int)sw.ElapsedMilliseconds;
        // 2) Stage transition — on the debounced reading (2 pings in a row ≈ 2 min) so a flapping ping
        //    does not switch LabVenture between direct write and the Uroboros buffer
        int prevStage = StageManager.Current;
        var stable = StageManager.Ping.Observe(reachable, prevStage);
        var pend = StageManager.Ping.PendingCount;
        ctx.Log.Info($"[PING] Aquadat reachable={reachable} ({pingMs}ms) stable={stable}" +
                     (pend > 0 ? $" (change pending {pend}/{StageManager.Ping.Required})" : "") + $" stage={prevStage}");

        if (stable)
        {
            if (prevStage == 0)
            {
                var dbPath = System.IO.Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");
                int earlyPending = 0;
                try { earlyPending = await AQtable.CountPendingAsync(dbPath, ct).ConfigureAwait(false); } catch { }

                if (earlyPending == 0)
                {
                    ctx.Log.Info("[PING] stage 0→1: Aquadat back online, no pending records");
                    StageManager.SetStage(1);
                }
                else
                {
                    ctx.Log.Info($"[PING] stage 0→2: Aquadat back online, {earlyPending} pending records, starting sync");
                    StageManager.SetStage(2);
                    _ = Task.Run(() => SyncPendingAsync(ctx, CancellationToken.None), CancellationToken.None);
                }
            }
            else if (prevStage == 2)
            {
                // Retry sync if previous attempt failed (stage stuck at 2)
                ctx.Log.Info("[PING] stage still 2: retrying sync");
                _ = Task.Run(() => SyncPendingAsync(ctx, CancellationToken.None), CancellationToken.None);
            }
            // stage 1: stay
        }
        else
        {
            if (prevStage == 1)
            {
                ctx.Log.Info("[PING] stage 1→0: Aquadat unreachable");
                StageManager.SetStage(0);
            }
            // stage 0 or 2: stay (if mid-sync and Aquadat drops again, remain stage 2 for next retry)
        }

        // 3) Count pending records
        int pending = 0;
        try
        {
            var dbPath = System.IO.Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");
            pending = AQtable.CountPendingAsync(dbPath).GetAwaiter().GetResult();
        }
        catch { }

        // 4) Register/heartbeat with BellBeast IotRoom
        await IotHeartbeatAsync(ctx, reachable, pingMs, pending, ct).ConfigureAwait(false);

        // 5) report the ping result (stage + heartbeat above still ran)
        if (!reachable)
            throw new HttpRequestException($"Aquadat unreachable ({pingMs} ms) {AquadatPingUrl}");
    }

    private static async Task IotHeartbeatAsync(EngineContext ctx, bool reachable, int pingMs, int pending, CancellationToken ct)
    {
        try
        {
            // Ensure we have a key
            if (_iotKey == null)
                await JoinAsync(ctx, ct).ConfigureAwait(false);

            if (_iotKey == null)
            {
                ctx.Log.Warn($"[PING] IotRoom join failed — BellBeast unreachable at {BellBeastBase}");
                return;
            }

            // PostData
            var state = new
            {
                stage = StageManager.Current,
                aquadat_reachable = reachable,
                last_ping_ms = pingMs,
                pending_count = pending
            };
            var json = System.Text.Json.JsonSerializer.Serialize(new { Key = _iotKey, Data = state });
            using var dataReq = new HttpRequestMessage(HttpMethod.Post, $"{BellBeastBase}/api/iot/room/data");
            dataReq.Content = new System.Net.Http.StringContent(json, System.Text.Encoding.UTF8, "application/json");
            using var dataResp = await _http.SendAsync(dataReq, ct).ConfigureAwait(false);
            ctx.Log.Info($"[PING] IotRoom data POST → {(int)dataResp.StatusCode}");

            if (dataResp.StatusCode == System.Net.HttpStatusCode.NotFound)
            {
                // key expired — rejoin
                lock (_keyLock) _iotKey = null;
                await JoinAsync(ctx, ct).ConfigureAwait(false);
            }

            // Poll (heartbeat prevents 5-min expire)
            if (_iotKey != null)
            {
                var pollJson = System.Text.Json.JsonSerializer.Serialize(new { Key = _iotKey });
                using var pollReq = new HttpRequestMessage(HttpMethod.Post, $"{BellBeastBase}/api/iot/room/poll");
                pollReq.Content = new System.Net.Http.StringContent(pollJson, System.Text.Encoding.UTF8, "application/json");
                await _http.SendAsync(pollReq, ct).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            ctx.Log.Warn($"[PING] IotRoom heartbeat failed: {ex.Message}");
        }
    }

    private static async Task JoinAsync(EngineContext ctx, CancellationToken ct)
    {
        var url = $"{BellBeastBase}/api/iot/room/join";
        ctx.Log.Info($"[PING] IotRoom join → {url}");
        try
        {
            var body = System.Text.Json.JsonSerializer.Serialize(new
            {
                DeviceName = "aquadat-connector",
                DeviceType = "service-monitor"
            });
            using var req = new HttpRequestMessage(HttpMethod.Post, url);
            req.Content = new System.Net.Http.StringContent(body, System.Text.Encoding.UTF8, "application/json");
            using var resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
            var text = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            ctx.Log.Info($"[PING] IotRoom join response {(int)resp.StatusCode}: {text}");
            if (resp.IsSuccessStatusCode)
            {
                using var doc = System.Text.Json.JsonDocument.Parse(text);
                if (doc.RootElement.TryGetProperty("key", out var kv))
                {
                    lock (_keyLock) _iotKey = kv.GetString();
                    ctx.Log.Info($"[PING] IotRoom key acquired: {_iotKey}");
                }
                else
                {
                    ctx.Log.Warn($"[PING] IotRoom join succeeded but no 'key' in response: {text}");
                }
            }
            else
            {
                ctx.Log.Warn($"[PING] IotRoom join failed {(int)resp.StatusCode}: {text}");
            }
        }
        catch (Exception ex)
        {
            ctx.Log.Warn($"[PING] IotRoom join exception: {ex.Message}");
        }
    }

    // Sync stage-0 pending records (synced=0) back to Aquadat
    private static async Task SyncPendingAsync(EngineContext ctx, CancellationToken ct)
    {
        // AQ2_WRITE picks where the stage-0 backup goes:
        //   0 / unset → aquadat1 (GraphQL) only
        //   1         → aquadat2 (ADFS SAML + REST) only
        //   2         → both. aquadat1 is primary: it alone decides synced=1 and the stage. aquadat2
        //               is a best-effort mirror of each batch aquadat1 accepted — a v2 failure is logged
        //               and never retried; a v1 failure stops the batch before v2 is called, so v2 is
        //               only sent once, after v1 takes the batch on a later ping.
        var aq2Write = (Environment.GetEnvironmentVariable("AQ2_WRITE") ?? "").Trim();
        if (aq2Write == "1")
        {
            await SyncPendingAquadat2Async(ctx, ct).ConfigureAwait(false);
            return;
        }
        bool mirrorV2 = aq2Write == "2";
        Uroboros.Aquadat2Session? v2Session = null;
        bool v2Tried = false;

        ctx.Log.Info($"[SYNC] Starting pending records sync to Aquadat{(mirrorV2 ? " (+ aquadat2 mirror)" : "")}");
        try
        {
            var dbPath = System.IO.Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");

            // Check pending count before attempting login — if nothing to sync, go straight to stage 1
            var earlyCount = await AQtable.CountPendingAsync(dbPath).ConfigureAwait(false);
            if (earlyCount == 0)
            {
                ctx.Log.Info("[SYNC] No pending records → stage 1 (skipped login)");
                StageManager.SetStage(1);
                return;
            }

            // Login to Aquadat using existing AquadatFastQuery (reads init.ini internally)
            var aqQuery = new AquadatFastCli.AquadatFastQuery();
            string token;
            try
            {
                token = await aqQuery.LoginToAPI(ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                ctx.Log.Error(ex, "[SYNC] Login failed, staying stage 2");
                return;
            }

            int batchSize = 100;
            while (true)
            {
                ct.ThrowIfCancellationRequested();

                var rows = await AQtable.ReadPendingBatchAllTablesAsync(dbPath, batchSize, ct).ConfigureAwait(false);
                if (rows.Count == 0)
                {
                    ctx.Log.Info("[SYNC] All pending records synced → stage 1");
                    StageManager.SetStage(1);
                    return;
                }

                try
                {
                    await AQtable.WritePendingToAquadatAsync(token, rows, ct).ConfigureAwait(false);
                    await AQtable.MarkSyncedAllTablesAsync(dbPath, rows, ct).ConfigureAwait(false);
                    ctx.Log.Info($"[SYNC] Synced {rows.Count} records");
                }
                catch (Exception ex)
                {
                    ctx.Log.Error(ex, "[SYNC] Batch write failed, will retry next ping cycle");
                    return; // stay stage 2, retry when ping fires again
                }

                if (mirrorV2)
                {
                    // best effort, after v1 accepted the batch — never affects synced flag or stage
                    try
                    {
                        if (!v2Tried)
                        {
                            v2Tried = true;
                            v2Session = await Uroboros.Aquadat2Session.GetSharedAsync(
                                log: m => ctx.Log.Info(m), ct: ct).ConfigureAwait(false);
                            if (v2Session is null)
                                ctx.Log.Warn("[SYNC/AQ2-mirror] aquadat2 login failed — mirror skipped for this sync run");
                        }
                        if (v2Session is not null)
                        {
                            await Uroboros.Aquadat2WriteCollector.WritePendingAsync(v2Session, rows, ct).ConfigureAwait(false);
                            ctx.Log.Info($"[SYNC/AQ2-mirror] Mirrored {rows.Count} records to aquadat2");
                        }
                    }
                    catch (OperationCanceledException) { throw; }
                    catch (Exception ex)
                    {
                        ctx.Log.Warn($"[SYNC/AQ2-mirror] {rows.Count} records not mirrored (not retried): {ex.Message}");
                    }
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            ctx.Log.Error(ex, "[SYNC] Unexpected error, staying stage 2");
        }
    }

    // aquadat2 variant of SyncPendingAsync: ADFS SAML login once, REST POST PTransJsonUpdate.
    // Same stage machine and batching as the old path; refresh-token handled inside the session.
    internal static async Task SyncPendingAquadat2Async(EngineContext ctx, CancellationToken ct)
    {
        ctx.Log.Info("[SYNC/AQ2] Starting pending records sync to aquadat2 (REST)");
        try
        {
            var dbPath = System.IO.Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");

            var earlyCount = await AQtable.CountPendingAsync(dbPath).ConfigureAwait(false);
            if (earlyCount == 0)
            {
                ctx.Log.Info("[SYNC/AQ2] No pending records → stage 1 (skipped login)");
                StageManager.SetStage(1);
                return;
            }

            var session = await Uroboros.Aquadat2Session.GetSharedAsync(
                log: m => ctx.Log.Info(m), ct: ct).ConfigureAwait(false);
            if (session is null)
            {
                ctx.Log.Error(new InvalidOperationException("aquadat2 login failed"), "[SYNC/AQ2] Login failed, staying stage 2");
                return;
            }

            int batchSize = 100;
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                var rows = await AQtable.ReadPendingBatchAllTablesAsync(dbPath, batchSize, ct).ConfigureAwait(false);
                if (rows.Count == 0)
                {
                    ctx.Log.Info("[SYNC/AQ2] All pending records synced → stage 1");
                    StageManager.SetStage(1);
                    return;
                }
                try
                {
                    await Uroboros.Aquadat2WriteCollector.WritePendingAsync(session, rows, ct).ConfigureAwait(false);
                    await AQtable.MarkSyncedAllTablesAsync(dbPath, rows, ct).ConfigureAwait(false);
                    ctx.Log.Info($"[SYNC/AQ2] Synced {rows.Count} records");
                }
                catch (Exception ex)
                {
                    ctx.Log.Error(ex, "[SYNC/AQ2] Batch write failed, will retry next ping cycle");
                    return;
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            ctx.Log.Error(ex, "[SYNC/AQ2] Unexpected error, staying stage 2");
        }
    }
}

#endregion

#region WEB Listener

// ==============================
// Web listener (HttpListener) : CLI :8888
// ==============================

public sealed class WebListener
{
    private readonly EngineContext _ctx;
    private readonly Scheduler _sched;
    private readonly StageGate _gate;
    private readonly TaskRegistry _reg;
    private readonly HttpListener _http = new();
    private readonly JsonSerializerOptions _jsonOpt = new(JsonSerializerDefaults.Web);
    private readonly AqApiModule.IAqFastApi _aq = new AqFastApiReal();
    private readonly TaskConfigService _cfg;
    private readonly TaskHealthTracker _health;
    private readonly NextRunTracker _nextRun;
    private readonly IPtcSeriesProvider _ptc;
    private readonly WayfarerIntegration _wayfarer;

    // set by Main after construction (optional so existing ctor callers stay valid)
    public StartupSequencer? Sequencer { get; init; }

    public WebListener(
        EngineContext ctx, Scheduler sched, StageGate gate, TaskRegistry reg,
        AqApiModule.IAqFastApi aq, TaskConfigService cfg, TaskHealthTracker health,
        NextRunTracker nextRun, IPtcSeriesProvider ptc, WayfarerIntegration wayfarer, string prefix)
    {
        _ctx = ctx ?? throw new ArgumentNullException(nameof(ctx));
        _sched = sched ?? throw new ArgumentNullException(nameof(sched));
        _gate = gate ?? throw new ArgumentNullException(nameof(gate));
        _reg = reg ?? throw new ArgumentNullException(nameof(reg));
        _aq = aq ?? throw new ArgumentNullException(nameof(aq));
        _ptc = ptc ?? throw new ArgumentNullException(nameof(ptc));
        _cfg = cfg;
        _health = health;
        _nextRun = nextRun;
        _wayfarer = wayfarer ?? throw new ArgumentNullException(nameof(wayfarer));

        if (string.IsNullOrWhiteSpace(prefix))
            throw new ArgumentException("prefix is required", nameof(prefix));

        _http.Prefixes.Add(prefix); // e.g. "http://+:8888/"
    }

    public WebListener(
    EngineContext ctx, Scheduler sched, StageGate gate, TaskRegistry reg,
    AqApiModule.IAqFastApi aq, TaskConfigService cfg, TaskHealthTracker health,
    NextRunTracker nextRun, WayfarerIntegration wayfarer, string prefix
)
    : this(ctx, sched, gate, reg, aq, cfg, health, nextRun,
           CreateDefaultPtcProvider(), wayfarer, prefix)
    {
    }

    public async Task RunAsync(CancellationToken ct)
    {
        // ✅ ให้ Ctrl+C ทำให้ listener หลุด GetContextAsync ได้แน่นอน
        using var _ = ct.Register(() =>
        {
            try { _http.Stop(); } catch { }
        });

        try
        {
            _ctx.Log.Info("[HTTP] Starting...");
            _http.Start();
            _ctx.Log.Info($"[HTTP] Listening at {string.Join(", ", _http.Prefixes)}");
        }
        catch (HttpListenerException ex) when (ex.ErrorCode == 183)
        {
            var prefix = _http.Prefixes.FirstOrDefault() ?? "(unknown)";
            var conflict = HttpPortDiagnostics.DescribeConflict(prefix);
            var message = conflict is null
                ? $"[HTTP] Start failed: prefix '{prefix}' is already in use. Stop the other instance or set UROBOROS_HTTP_PREFIX."
                : $"[HTTP] Start failed: prefix '{prefix}' is already in use by {conflict}. Stop the other instance or set UROBOROS_HTTP_PREFIX.";

            _ctx.Log.Error(ex, message);
            throw new InvalidOperationException(message, ex);
        }
        catch (Exception ex)
        {
            _ctx.Log.Error(ex, "[HTTP] Start failed");
            throw;
        }

        try
        {
            while (!ct.IsCancellationRequested)
            {
                HttpListenerContext getCtx;
                try
                {
                    // ✅ ตัด WaitAsync(ct) ออก (ตัวนี้ทำหลายเคสพัง/ค้าง)
                    getCtx = await _http.GetContextAsync();
                }
                catch (HttpListenerException)
                {
                    break; // Stop() จะทำให้หลุดมาทางนี้
                }
                catch (ObjectDisposedException)
                {
                    break;
                }

                HandleAsync(getCtx, ct); // fire-and-forget per request
            }
        }
        finally
        {
            try { _http.Close(); } catch { }
            _ctx.Log.Info("[HTTP] Stopped");
        }
    }

    private async Task HandleAsync(HttpListenerContext hc, CancellationToken ct)
    {
        try
        {
            var req = hc.Request;
            var resp = hc.Response;
            var path = (req.Url?.AbsolutePath ?? "/").TrimEnd('/');
            if (path.Length == 0) path = "/";

            // ✅ CORS preflight (Chrome fetch)
            if (req.HttpMethod == "OPTIONS")
            {
                ApplyCors(hc.Response);
                hc.Response.StatusCode = 204;
                hc.Response.OutputStream.Close();
                return;
            }

            if (await WayfarerApiHandler.TryHandleAsync(
                hc,
                _ctx,
                _sched,
                _reg,
                _cfg,
                _health,
                _nextRun,
                _wayfarer,
                _jsonOpt,
                WriteJsonAsync,
                ReadBodyAsync,
                ct).ConfigureAwait(false))
            {
                return;
            }

            // --- routing ---
            if (req.HttpMethod == "GET" && path == "/health")
            {
                // LabVenture CAR attachments (car_files beside labventure.db, ~40 MB per CAR) + free disk on that drive.
                // Cached 60 s; never fails /health.
                object? carFiles = null;
                try
                {
                    var cf = Uroboros.LabVentureStorage.ProbeCached(TimeSpan.FromSeconds(60));
                    carFiles = new
                    {
                        path = cf.Path,
                        exists = cf.Exists,
                        files = cf.Files,
                        bytes = cf.Bytes,
                        disk_root = cf.DiskRoot,
                        disk_free_bytes = cf.DiskFreeBytes,
                        disk_total_bytes = cf.DiskTotalBytes,
                        error = cf.Error,
                    };
                }
                catch (Exception ex) { carFiles = new { error = ex.Message }; }

                await WriteJsonAsync(hc, 200, new
                {
                    ok = true,
                    serverTsUtc = _ctx.Clock.UtcNow,
                    paused = _gate.IsPaused,
                    labventure_car_files = carFiles
                });
                return;
            }

            if (req.HttpMethod == "GET" && path == "/tasks")
            {
                await WriteJsonAsync(hc, 200, new
                {
                    tasks = _reg.ListNames(),
                    paused = _gate.IsPaused,
                    serverTsUtc = _ctx.Clock.UtcNow
                });
                return;
            }

            if (req.HttpMethod == "GET" && path == "/tasks/running")
            {
                var running = _sched.SnapshotRunning()
                    .Select(x => new
                    {
                        id = x.Id,
                        name = x.Name,
                        group = x.Group,
                        startedAtUtc = x.StartedAt,
                        priority = x.Priority.ToString()
                    })
                    .ToList();

                await WriteJsonAsync(hc, 200, new { running, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            // POST /tasks/enqueue 
            if (req.HttpMethod == "POST" && path == "/tasks/enqueue")
            {
                var body = await ReadBodyAsync(req, ct);
                var dto = JsonSerializer.Deserialize<EnqueueDto>(body, _jsonOpt);

                if (dto is null || string.IsNullOrWhiteSpace(dto.Name))
                {
                    await WriteJsonAsync(hc, 400, new { ok = false, error = "Missing name" });
                    return;
                }

                var name = dto.Name.Trim();

                if (!_reg.TryCreate(name, out var task))
                {
                    await WriteJsonAsync(hc, 404, new { ok = false, error = "Unknown task", name });
                    return;
                }

                var ok = _sched.TryEnqueue(task);
                await WriteJsonAsync(hc, ok ? 200 : 409, new
                {
                    ok,
                    paused = _gate.IsPaused,
                    serverTsUtc = _ctx.Clock.UtcNow
                });
                return;
            }

            // POST /tasks/cancel/{guid}
            if (req.HttpMethod == "POST" && path.StartsWith("/tasks/cancel/", StringComparison.OrdinalIgnoreCase))
            {
                var idText = path["/tasks/cancel/".Length..];
                if (!Guid.TryParse(idText, out var id))
                {
                    await WriteJsonAsync(hc, 400, new { ok = false, error = "Bad GUID" });
                    return;
                }

                var ok = _sched.Cancel(id);
                await WriteJsonAsync(hc, ok ? 200 : 404, new { ok, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            if (req.HttpMethod == "POST" && path == "/stage/pause")
            {
                _gate.Pause();
                await WriteJsonAsync(hc, 200, new { ok = true, paused = true, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            if (req.HttpMethod == "POST" && path == "/stage/resume")
            {
                _gate.Resume();
                await WriteJsonAsync(hc, 200, new { ok = true, paused = false, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            if (req.HttpMethod == "POST" && path == "/stage/checkpoint-clone")
            {
                _gate.Pause();
                _sched.CancelAll();

                await _ctx.Db.CheckpointAsync(ct);
                await _ctx.Db.CloneSnapshotAsync(ct);

                _gate.Resume();

                await WriteJsonAsync(hc, 200, new { ok = true, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            // GET /admin/tasks/config
            if (req.HttpMethod == "GET" && path == "/admin/tasks/config")
            {
                var snap = _cfg.Snapshot();
                var rows = new List<TaskConfigRowDto>();

                foreach (var name in _reg.ListNames())
                {
                    _reg.TryCreate(name, out var task);
                    var spec = task.Spec;

                    var enabled = snap.Map.TryGetValue(spec.Name, out var c) ? c.Enabled : true;
                    var intervalMs = snap.Map.TryGetValue(spec.Name, out c) ? c.IntervalMs : 5000;
                    var toOv = snap.Map.TryGetValue(spec.Name, out c) ? c.TimeoutOverrideMs : null;
                    var upd = snap.Map.TryGetValue(spec.Name, out c) ? c.UpdatedAtUnixMs : 0;

                    rows.Add(new TaskConfigRowDto(
                        Name: spec.Name,
                        Group: spec.Group,
                        Priority: spec.Priority.ToString(),
                        Policy: spec.Policy.ToString(),
                        SpecTimeoutMs: spec.Timeout is null ? null : (int)spec.Timeout.Value.TotalMilliseconds,
                        Enabled: enabled,
                        IntervalMs: intervalMs,
                        TimeoutOverrideMs: toOv,
                        UpdatedAtUnixMs: upd
                    ));
                }

                await WriteJsonAsync(hc, 200, new
                {
                    ok = true,
                    loadedAtUtc = snap.LoadedAtUtc,
                    paused = _gate.IsPaused,
                    tasks = rows
                });
                return;
            }

            // POST /admin/tasks/config body: { "updates":[{"name":"TPS_refresh","enabled":true,"intervalMs":5000}] }
            if (req.HttpMethod == "POST" && path == "/admin/tasks/config")
            {
                var body = await ReadBodyAsync(req, ct);
                var dto = JsonSerializer.Deserialize<ConfigUpdateDto>(body, _jsonOpt);

                if (dto?.Updates is null || dto.Updates.Count == 0)
                {
                    await WriteJsonAsync(hc, 400, new { ok = false, error = "Missing updates" });
                    return;
                }

                var updates = dto.Updates.Select(x => new TaskConfigService.UpdateItem(
                    Name: x.Name ?? "",
                    Enabled: x.Enabled,
                    IntervalMs: x.IntervalMs,
                    TimeoutOverrideMs: x.TimeoutOverrideMs
                ));

                var r = await _cfg.ApplyUpdatesAsync(updates, ct).ConfigureAwait(false);
                if (!r.Ok)
                {
                    await WriteJsonAsync(hc, 409, new { ok = false, error = r.Error });
                    return;
                }

                await WriteJsonAsync(hc, 200, new { ok = true, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            // GET /admin/aquadat/version → which Aquadat (1|2) the engine is talking to, and why.
            // BellBeast admin screen reads this to show the current mode.
            if (req.HttpMethod == "GET" && path == "/admin/aquadat/version")
            {
                await WriteJsonAsync(hc, 200, new
                {
                    ok = true,
                    version = (int)Uroboros.AquadatProfile.Current,
                    source = Uroboros.AquadatProfile.Source,            // "runtime" | "env" | "default"
                    runtimeOverride = Uroboros.AquadatProfile.RuntimeOverrideOrNull, // null = following env/default
                    serverTsUtc = _ctx.Clock.UtcNow
                });
                return;
            }

            // POST /admin/aquadat/version  body: { "version": 1|2, "by": "<signed-in operator>" }
            //   version 0 (or null) clears the runtime override → back to env AQUADAT_VERSION / default.
            // Flips the whole path (data API + credentials + brute-force) and drops the cached aquadat2
            // session; takes effect on the next task run. BellBeast posts this from its admin screen.
            if (req.HttpMethod == "POST" && path == "/admin/aquadat/version")
            {
                var body = await ReadBodyAsync(req, ct);
                var dto = JsonSerializer.Deserialize<AquadatVersionDto>(body, _jsonOpt);
                if (dto is null || dto.Version is null)
                {
                    await WriteJsonAsync(hc, 400, new { ok = false, error = "Missing version (1, 2, or 0 to clear)" });
                    return;
                }
                if (dto.Version is not (0 or 1 or 2))
                {
                    await WriteJsonAsync(hc, 400, new { ok = false, error = "version must be 1, 2, or 0 (clear)" });
                    return;
                }

                if (dto.Version == 0)
                    await Uroboros.AquadatProfile.ClearRuntimeOverrideAsync(dto.By, ct).ConfigureAwait(false);
                else
                    await Uroboros.AquadatProfile.SetVersionAsync((Uroboros.AquadatVersion)dto.Version.Value, dto.By, ct).ConfigureAwait(false);

                await WriteJsonAsync(hc, 200, new
                {
                    ok = true,
                    version = (int)Uroboros.AquadatProfile.Current,
                    source = Uroboros.AquadatProfile.Source,
                    serverTsUtc = _ctx.Clock.UtcNow
                });
                return;
            }

            // GET /admin/tasks/status
            if (req.HttpMethod == "GET" && path == "/admin/tasks/status")
            {
                var snap = _cfg.Snapshot();
                var running = _sched.SnapshotRunning();

                var runByName = running
                    .GroupBy(x => x.Name, StringComparer.OrdinalIgnoreCase)
                    .ToDictionary(g => g.Key, g => g.First(), StringComparer.OrdinalIgnoreCase);

                var rows = new List<TaskStatusRowDto>();

                foreach (var name in _reg.ListNames())
                {
                    _reg.TryCreate(name, out var task);
                    var spec = task.Spec;

                    var specEnabled = snap.IsEnabled(spec.Name);
                    var effective = specEnabled && !_gate.IsPaused;

                    var isRunning = runByName.TryGetValue(spec.Name, out var rinfo);
                    var started = isRunning ? rinfo!.StartedAt : (DateTimeOffset?)null;
                    var runMs = isRunning ? (long?)(DateTimeOffset.UtcNow - rinfo!.StartedAt).TotalMilliseconds : null;
                    DateTimeOffset? next = _nextRun.GetNext(spec.Name);

                    // ✅ ForceRun hint: use task_settings.updated_at_unixms as an earlier "next" when it's near-future.
                    // UI expects NextRunAtUtc to change immediately after /admin/tasks/forcerun.
                    if (snap.Map.TryGetValue(spec.Name, out var rcfg) && rcfg.Enabled)
                    {
                        try
                        {
                            var dueUtc = DateTimeOffset.FromUnixTimeMilliseconds(rcfg.UpdatedAtUnixMs);
                            var nowUtc = _ctx.Clock.UtcNow;

                            // accept only "near now" to avoid permanently overriding scheduler next
                            if (dueUtc >= nowUtc.AddSeconds(-1) && dueUtc <= nowUtc.AddMinutes(30))
                            {
                                if (!next.HasValue || dueUtc < next.Value)
                                    next = dueUtc;
                            }
                        }
                        catch
                        {
                            // ignore bad unixms
                        }
                    }

                    var h = _health.Get(spec.Name);

                    rows.Add(new TaskStatusRowDto(
                        Name: spec.Name,
                        Group: spec.Group,
                        SpecEnabled: specEnabled,
                        EffectiveEnabled: effective,
                        Running: isRunning,
                        RunningId: isRunning ? rinfo!.Id : null,
                        StartedAtUtc: started,
                        RunningMs: runMs,
                        NextRunAtUtc: next,
                        LastOkAtUtc: h.LastOkAtUtc,
                        LastFailAtUtc: h.LastFailAtUtc,
                        LastError: h.LastError,
                        LastDurationMs: h.LastDurationMs
                    ));
                }

                await WriteJsonAsync(hc, 200, new
                {
                    ok = true,
                    paused = _gate.IsPaused,
                    loadedAtUtc = snap.LoadedAtUtc,
                    serverTsUtc = _ctx.Clock.UtcNow,
                    tasks = rows
                });
                return;
            }

            // POST /admin/pause  (pause only — also stops a running sequential start, otherwise it would resume at the end)
            if (req.HttpMethod == "POST" && path == "/admin/pause")
            {
                Sequencer?.Cancel();
                _gate.Pause();
                await WriteJsonAsync(hc, 200, new { ok = true, paused = true, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            // POST /admin/resume
            // ✅ kick: enabled tasks run right away (TriggerLoop re-seeds NextRunUtc) instead of waiting a full interval
            if (req.HttpMethod == "POST" && path == "/admin/resume")
            {
                if (Sequencer?.IsRunning == true)
                {
                    await WriteJsonAsync(hc, 409, new { ok = false, error = "sequence_running", serverTsUtc = _ctx.Clock.UtcNow });
                    return;
                }

                _gate.Resume(kick: true);
                await WriteJsonAsync(hc, 200, new { ok = true, paused = false, kicked = true, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            // POST /admin/sequence/start  body: {source} -> run every enabled task one at a time, then resume
            if (req.HttpMethod == "POST" && path == "/admin/sequence/start")
            {
                if (Sequencer is null)
                {
                    await WriteJsonAsync(hc, 503, new { ok = false, error = "sequencer_unavailable" });
                    return;
                }

                string source = "admin";
                try
                {
                    var body = await ReadBodyAsync(req, ct);
                    using var doc = JsonDocument.Parse(body);
                    if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                        doc.RootElement.TryGetProperty("source", out var s) && s.ValueKind == JsonValueKind.String)
                        source = s.GetString() ?? source;
                }
                catch { /* bad body -> default source */ }

                var (started, runId, _) = Sequencer.Start(source);
                await WriteJsonAsync(hc, started ? 202 : 409, started
                    ? new { ok = true, runId, error = (string?)null, serverTsUtc = _ctx.Clock.UtcNow }
                    : new { ok = false, runId, error = (string?)"already_running", serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            // GET /admin/sequence/status
            if (req.HttpMethod == "GET" && path == "/admin/sequence/status")
            {
                if (Sequencer is null)
                {
                    await WriteJsonAsync(hc, 503, new { ok = false, error = "sequencer_unavailable" });
                    return;
                }

                var st = Sequencer.GetStatus();
                await WriteJsonAsync(hc, 200, new
                {
                    ok = true,
                    st.State,
                    st.RunId,
                    st.Source,
                    st.StartedAtUtc,
                    st.FinishedAtUtc,
                    st.CurrentIndex,
                    st.Total,
                    paused = _gate.IsPaused,
                    steps = st.Steps,
                    serverTsUtc = _ctx.Clock.UtcNow
                });
                return;
            }

            // POST /admin/sequence/cancel
            if (req.HttpMethod == "POST" && path == "/admin/sequence/cancel")
            {
                var canceled = Sequencer?.Cancel() ?? false;
                await WriteJsonAsync(hc, 200, new { ok = true, canceled, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }

            // POST /admin/cancelall
            if (req.HttpMethod == "POST" && path == "/admin/cancelall")
            {
                var any = _sched.CancelAll();
                await WriteJsonAsync(hc, 200, new { ok = true, anyCanceled = any, serverTsUtc = _ctx.Clock.UtcNow });
                return;
            }
            // POST /admin/tasks/forcerun
            if (req.HttpMethod == "POST" && path == "/admin/tasks/forcerun")
            {
                try
                {
                    long? dueUnixMs = null;
                    bool enabledOnly = true;

                    if (req.HasEntityBody)
                    {
                        using var sr = new StreamReader(req.InputStream, req.ContentEncoding ?? Encoding.UTF8, true, 4096, leaveOpen: true);
                        var body = await sr.ReadToEndAsync().ConfigureAwait(false);

                        if (!string.IsNullOrWhiteSpace(body))
                        {
                            using var doc = JsonDocument.Parse(body);
                            var root = doc.RootElement;

                            if (root.TryGetProperty("dueUnixMs", out var pDue))
                            {
                                if (pDue.ValueKind == JsonValueKind.Number && pDue.TryGetInt64(out var v))
                                    dueUnixMs = v;
                            }

                            if (root.TryGetProperty("enabledOnly", out var pEn))
                            {
                                if (pEn.ValueKind == JsonValueKind.False)
                                    enabledOnly = false;
                            }
                        }
                    }

                    var nowUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                    var due = dueUnixMs ?? (nowUnixMs + 3000);

                    // ✅ เรียก service ตรง ๆ
                    var affected = await _cfg.ForceRunAsync(due, enabledOnly, ct).ConfigureAwait(false);

                    await WriteJsonAsync(hc, 200, new
                    {
                        ok = true,
                        updated = affected,
                        enabledOnly,
                        dueUnixMs = due,
                        serverTsUtc = _ctx.Clock.UtcNow
                    });

                    return;
                }
                catch (Exception ex)
                {
                    await WriteJsonAsync(hc, 500, new
                    {
                        ok = false,
                        error = "forcerun_error",
                        message = ex.Message,
                        serverTsUtc = _ctx.Clock.UtcNow
                    });
                    return;
                }
            }

            if (req.HttpMethod == "GET" && path == "/favicon.ico")
            {
                hc.Response.StatusCode = 204; // No Content
                hc.Response.OutputStream.Close();
                return;
            }

            // connector box API: everything under /api/cb (routes in CbApi.cs; BellBeast proxies these)
            if (CbHandlers.IsCbPath(path))
            {
                await CbHandlers.HandleAsync(hc, path, ct);
                return;
            }

            if (req.HttpMethod == "POST" && path == "/api/verify")
            {
                await AqApiModule.HandleVerifyAsync(hc, _ctx, _aq, ct);
                return;
            }

            if (req.HttpMethod == "POST" && path == "/api/process")
            {
                await AqApiModule.HandleProcessAsync(hc, _ctx, _aq, ct);
                return;
            }

            if (req.HttpMethod == "GET" && path == "/api/lookup/products")
            {
                await LookupHandlers.HandleLookupProductsAsync(hc, ct);
                return;
            }

            if (req.HttpMethod == "GET" && path == "/api/lookup/companies")
            {
                await LookupHandlers.HandleLookupCompaniesAsync(hc, ct);
                return;
            }

            if (req.HttpMethod == "POST" && path == "/api/chem_report/export")
            {
                await ChemReportHandlers.HandleChemReportExportAsync(hc, ct);
                return;
            }

            if (req.HttpMethod == "POST" && path == "/api/chem_report")
            {
                await ChemReportQueryHandlers.HandleChemReportQueryAsync(hc, ct);
                return;
            }

            // GET /api/ptc/keys
            if (req.HttpMethod == "GET" && path == "/api/ptc/keys")
            {
                var keys = _ptc.ListKeys();
                await WriteJsonAsync(hc, 200, new
                {
                    ok = true,
                    keys,
                    serverTsUtc = _ctx.Clock.UtcNow
                });
                return;
            }

            // GET /api/ptc/series?key=UZ5411P
            if (req.HttpMethod == "GET" && path == "/api/ptc/series")
            {
                var key = (req.QueryString["key"] ?? "").Trim();
                if (string.IsNullOrWhiteSpace(key))
                {
                    await WriteJsonAsync(hc, 400, new { ok = false, error = "Missing key", serverTsUtc = _ctx.Clock.UtcNow });
                    return;
                }

                var points = _ptc.GetSeries(key);
                await WriteJsonAsync(hc, 200, new
                {
                    ok = true,
                    key,
                    points,
                    count = points.Count,
                    serverTsUtc = _ctx.Clock.UtcNow
                });
                return;
            }

            // OPTIONS/POST /api/online_lab
            if (path == "/api/online_lab")
            {
                if (req.HttpMethod == "OPTIONS")
                {
                    OnlineLabHandlers.WritePreflight(hc);
                    return;
                }

                if (req.HttpMethod == "POST")
                {
                    await OnlineLabHandlers.HandleOnlineLabAsync(hc, _ctx, ct);
                    return;
                }
            }

            if (path == "/api/dps/summary")
            {
                if (req.HttpMethod == "OPTIONS")
                {
                    DpsHandlers.WritePreflight(hc);
                    return;
                }

                if (req.HttpMethod == "GET")
                {
                    await DpsHandlers.HandleDpsSummaryAsync(hc, _ctx, ct);
                    return;
                }
            }

            if (path == "/api/tps/summary")
            {
                if (req.HttpMethod == "OPTIONS")
                {
                    TpsHandlers.WritePreflight(hc);
                    return;
                }

                if (req.HttpMethod == "GET")
                {
                    await TpsHandlers.HandleTpsSummaryAsync(hc, _ctx, ct);
                    return;
                }
            }

            if (path == "/api/rws/summary")
            {
                if (req.HttpMethod == "OPTIONS")
                {
                    TpsHandlers.WritePreflight(hc);
                    return;
                }

                if (req.HttpMethod == "GET")
                {
                    await RwsHandlers.HandleRwsSummaryAsync(hc, _ctx, ct);
                    return;
                }
            }

            if (path == "/api/chem/summary")
            {
                if (req.HttpMethod == "OPTIONS")
                {
                    TpsHandlers.WritePreflight(hc); // หรือ ChemHandlers.WritePreflight ก็ได้
                    return;
                }

                if (req.HttpMethod == "GET")
                {
                    await ChemHandlers.HandleChemSummaryAsync(hc, _ctx, ct);
                    return;
                }
            }

            if (path == "/api/wdata")
            {
                if (req.HttpMethod == "OPTIONS")
                {
                    WdataHandlers.WritePreflight(hc);
                    return;
                }

                if (req.HttpMethod == "GET")
                {
                    await WdataHandlers.HandleWdataAsync(hc, _ctx, ct);
                    return;
                }
            }

            if (path == "/api/event/summary")
            {
                if (req.HttpMethod == "OPTIONS")
                {
                    EventHandlers.WritePreflight(hc);
                    return;
                }

                if (req.HttpMethod == "GET")
                {
                    await EventHandlers.HandleEventSummaryAsync(hc, _ctx, ct);
                    return;
                }
            }

            if (path.Equals("/api/cldetector/summary", StringComparison.OrdinalIgnoreCase))
            {
                await ClDetectorHandlers.HandleClDetectorSummaryAsync(hc, _ctx, ct);
                return;
            }

            // Chem lab QC for LabVenture (LAB_* in chemlab.db) — see Listener_CHEMLAB.cs
            if (ChemLabHandlers.Matches(path))
            {
                await ChemLabHandlers.HandleAsync(hc, path, ct).ConfigureAwait(false);
                return;
            }

            if (req.HttpMethod == "POST" && path == "/api/lab/summary")
            {
                await LabSummaryModule.HandlePostAsync(hc, _jsonOpt, ct).ConfigureAwait(false);
                return;
            }

            if (req.HttpMethod == "GET" && path == "/api/clarifier/summary")
            {
                await ClarifierSummaryModule.HandleGetAsync(hc).ConfigureAwait(false);
                return;
            }

            if (req.HttpMethod == "GET" && path == "/admin/test/run")
            {
                try
                {
                    var report = Uroboros.SelfTest.SelfTestRunner.RunAll();
                    await WriteJsonAsync(hc, 200, report);
                }
                catch (Exception testEx)
                {
                    await WriteJsonAsync(hc, 500, new { ok = false, error = testEx.Message });
                }
                return;
            }

            // ---- CLAW endpoints (MCP) ----
            if (path == "/api/claw/summary")
            {
                if (req.HttpMethod == "OPTIONS") { ClawHandlers.WritePreflight(hc); return; }
                if (req.HttpMethod == "GET")
                {
                    await ClawHandlers.HandleClawSummaryAsync(hc, _ctx, ct);
                    return;
                }
            }

            if (req.HttpMethod == "GET" && path == "/api/claw/schema")
            {
                await ClawHandlers.HandleClawSchemaAsync(hc, _ctx, ct);
                return;
            }

            // ---- Alarm engine endpoints ----
            if (req.HttpMethod == "GET" && path == "/api/metrics/schema")
            {
                await MetricsSchemaHandlers.HandleSchemaAsync(hc, _ctx, ct);
                return;
            }

            if (req.HttpMethod == "GET" && path == "/api/alarm/monitor")
            {
                await MetricsSchemaHandlers.HandleMonitorAsync(hc, _ctx, ct);
                return;
            }

            if (req.HttpMethod == "GET" && path == "/api/metrics/history")
            {
                await MetricsSchemaHandlers.HandleHistoryAsync(hc, _ctx, ct);
                return;
            }

            // test mode: in-memory fake lab values (AlarmTestOverlay.cs) — LabVenture /config test panel
            if (path == "/api/alarm/test/lab")
            {
                await AlarmTestHandlers.HandleAsync(hc, ct);
                return;
            }
            // test mode: fake realtime values seen only by the alarm evaluator (e.g. CHEM1.cl_S3)
            if (path == "/api/alarm/test/realtime")
            {
                await AlarmTestHandlers.HandleRealtimeAsync(hc, ct);
                return;
            }

            if (req.HttpMethod == "GET" && path == "/api/alarm/state")
            {
                await MetricsSchemaHandlers.HandleStateAsync(hc, _ctx, ct);
                return;
            }

            // POST /api/operator/record — receive LabVenture writes in stage 0
            if (req.HttpMethod == "POST" && path == "/api/operator/record")
            {
                var body = await ReadBodyAsync(req, ct);
                try
                {
                    using var doc = JsonDocument.Parse(body);
                    var root = doc.RootElement;

                    root.TryGetProperty("station_id", out var stationEl);
                    var stationId = stationEl.ValueKind == JsonValueKind.String ? stationEl.GetString() ?? "" : "";

                    if (!root.TryGetProperty("records", out var recordsEl) || recordsEl.ValueKind != JsonValueKind.Array)
                    {
                        await WriteJsonAsync(hc, 400, new { ok = false, error = "records array required" });
                        return;
                    }

                    var dbPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");
                    int saved = 0;

                    foreach (var rec in recordsEl.EnumerateArray())
                    {
                        int cfgId = 0; int plantId = 1;
                        string transType = ""; string ts = ""; double? val = null; string? valTxt = null;

                        if (rec.TryGetProperty("configparam_id", out var cfgEl)) cfgId = cfgEl.ValueKind == JsonValueKind.Number ? cfgEl.GetInt32() : 0;
                        if (rec.TryGetProperty("plant_id", out var pEl) && pEl.ValueKind == JsonValueKind.Number) plantId = pEl.GetInt32();
                        if (rec.TryGetProperty("trans_type", out var ttEl) && ttEl.ValueKind == JsonValueKind.String) transType = ttEl.GetString() ?? "";
                        if (rec.TryGetProperty("trans_value", out var tvEl) && tvEl.ValueKind == JsonValueKind.String)
                        {
                            var vStr = tvEl.GetString() ?? "";
                            if (double.TryParse(vStr, System.Globalization.NumberStyles.Any, System.Globalization.CultureInfo.InvariantCulture, out var dv))
                                val = dv;
                            else
                                valTxt = vStr;
                        }

                        // Build ISO timestamp from trans_dtm + trans_time
                        var date = "";
                        var time = "00:00:00";
                        if (rec.TryGetProperty("trans_dtm", out var dtEl) && dtEl.ValueKind == JsonValueKind.String) date = dtEl.GetString() ?? "";
                        if (rec.TryGetProperty("trans_time", out var tmEl) && tmEl.ValueKind == JsonValueKind.String) time = tmEl.GetString() ?? "00:00:00";
                        ts = date.Length >= 10 ? $"{date[..10]} {time}" : "";

                        if (cfgId == 0 || ts.Length == 0) continue;

                        await AQtable.UpsertOperatorRecordRoutedAsync(cfgId, plantId, transType, ts, val, valTxt, stationId, dbPath, OperatorRouting.DashboardIds, ct).ConfigureAwait(false);
                        saved++;
                    }

                    await WriteJsonAsync(hc, 200, new { ok = true, saved, station_id = stationId });
                }
                catch (Exception ex)
                {
                    _ctx.Log.Error(ex, "[API operator/record] error");
                    await WriteJsonAsync(hc, 500, new { ok = false, error = ex.Message });
                }
                return;
            }

            // GET /api/operator/data?configIDs=1,2,3[&date=yyyy-MM-dd] — return records for given configIDs
            if (req.HttpMethod == "GET" && path == "/api/operator/data")
            {
                var qs = req.QueryString;
                var configIdsParam = qs["configIDs"] ?? qs["configids"] ?? "";
                var configIds = configIdsParam
                    .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                    .Select(s => int.TryParse(s, out var id) ? id : 0)
                    .Where(id => id > 0)
                    .ToList();
                var dateParam = qs["date"]?.Trim();

                if (configIds.Count == 0)
                {
                    await WriteJsonAsync(hc, 200, Array.Empty<object>());
                    return;
                }

                try
                {
                    var dbPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");
                    var rows = await AQtable.ReadOperatorDataAsync(dbPath, configIds, dateParam, ct).ConfigureAwait(false);
                    var result = rows.Select(r => new
                    {
                        configID   = r.ConfigId,
                        ts         = r.Ts,
                        value      = r.Value,
                        value_text = r.ValueText,
                    }).ToArray();
                    await WriteJsonAsync(hc, 200, result);
                }
                catch (Exception ex)
                {
                    _ctx.Log.Error(ex, "[API operator/data] error");
                    await WriteJsonAsync(hc, 500, new { ok = false, error = ex.Message });
                }
                return;
            }

            // GET /api/stage — return current stage for LabVenture/BellBeast polling
            if (req.HttpMethod == "GET" && path == "/api/stage")
            {
                await WriteJsonAsync(hc, 200, new
                {
                    stage = Uroboros.StageManager.Current,
                    serverTsUtc = _ctx.Clock.UtcNow
                });
                return;
            }

            await WriteJsonAsync(hc, 404, new { ok = false, error = "Not found", path });
        }
        catch (Exception ex)
        {
            _ctx.Log.Error(ex, "[HTTP] handler error");
            try { await WriteJsonAsync(hc, 500, new { ok = false, error = "Internal error" }); } catch { }
        }
    }

    private sealed record EnqueueDto(string Name);

    // POST /admin/aquadat/version body
    private sealed class AquadatVersionDto
    {
        public int? Version { get; set; }   // 1 | 2 | 0 (clear)
        public string? By { get; set; }     // signed-in operator, forwarded by BellBeast
    }
    // inside WebListener
    private sealed class ConfigUpdateDto
    {
        public List<ConfigUpdateItem>? Updates { get; set; }
    }

    private sealed class ConfigUpdateItem
    {
        public string? Name { get; set; }
        public bool? Enabled { get; set; }
        public int? IntervalMs { get; set; }
        public int? TimeoutOverrideMs { get; set; }
    }

    private static async Task<string> ReadBodyAsync(HttpListenerRequest req, CancellationToken ct)
    {
        // ✅ กัน body ว่าง (fetch บางทียิงมา "")
        if (!req.HasEntityBody) return "{}";
        using var sr = new System.IO.StreamReader(req.InputStream, req.ContentEncoding ?? Encoding.UTF8);
        var s = await sr.ReadToEndAsync(ct);
        return string.IsNullOrWhiteSpace(s) ? "{}" : s;
    }

    private static void ApplyCors(HttpListenerResponse res)
    {
        // ✅ ให้ Chrome DevTools/fetch เรียกได้
        res.Headers["Access-Control-Allow-Origin"] = "*";
        res.Headers["Access-Control-Allow-Methods"] = "GET,POST,OPTIONS";
        res.Headers["Access-Control-Allow-Headers"] = "Content-Type";
    }

    private async Task WriteJsonAsync(HttpListenerContext hc, int statusCode, object payload)
    {
        var res = hc.Response;

        // ✅ ใส่ CORS ทุก response
        ApplyCors(res);

        res.StatusCode = statusCode;
        res.ContentType = "application/json; charset=utf-8";

        var json = JsonSerializer.Serialize(payload, _jsonOpt);
        var bytes = Encoding.UTF8.GetBytes(json);

        res.ContentLength64 = bytes.Length;
        await res.OutputStream.WriteAsync(bytes, 0, bytes.Length);
        res.OutputStream.Close();
    }

    private static IPtcSeriesProvider CreateDefaultPtcProvider()
    {
        var baseDir = AppContext.BaseDirectory;
        var dbPath = Path.Combine(baseDir, "data.db"); // ✅ ตามที่คุณกำหนด
        return new SqliteUpperLowerProvider(dbPath);
    }
}

internal static class HttpPortDiagnostics
{
    public static string? DescribeConflict(string prefix)
    {
        try
        {
            var uri = new Uri(prefix);
            var port = uri.Port;
            if (port <= 0) return null;

            var listeners = IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners();
            if (!listeners.Any(ep => ep.Port == port))
                return null;

            var psi = new ProcessStartInfo
            {
                FileName = "netsh",
                Arguments = "http show servicestate",
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            };

            using var proc = Process.Start(psi);
            if (proc is null) return $"another HTTP.sys listener on port {port}";

            var output = proc.StandardOutput.ReadToEnd();
            proc.WaitForExit(3000);

            var lines = output.Split(new[] { "\r\n", "\n" }, StringSplitOptions.None);
            for (var i = 0; i < lines.Length; i++)
            {
                if (!lines[i].Contains($":{port}/", StringComparison.OrdinalIgnoreCase))
                    continue;

                string? processId = null;
                string? service = null;

                for (var j = i; j < Math.Min(i + 20, lines.Length); j++)
                {
                    var trimmed = lines[j].Trim();
                    if (trimmed.StartsWith("ID:", StringComparison.OrdinalIgnoreCase))
                        processId = trimmed["ID:".Length..].Split(',')[0].Trim();
                    else if (trimmed.StartsWith("Services:", StringComparison.OrdinalIgnoreCase))
                        service = trimmed["Services:".Length..].Trim();
                }

                if (!string.IsNullOrWhiteSpace(service) && !string.IsNullOrWhiteSpace(processId))
                    return $"process {processId} ({service}) on port {port}";
                if (!string.IsNullOrWhiteSpace(processId))
                    return $"process {processId} on port {port}";
            }

            return $"another HTTP.sys listener on port {port}";
        }
        catch
        {
            return null;
        }
    }
}
#endregion

// ==============================
// Dashboard configID set — used to route stage-0 writes to the correct table
// ==============================
public static class OperatorRouting
{
    // These are the configIDs managed by AquadatQueryTask (AQ_readings_narrow_v2)
    // Any other configID goes to AQ_readings_operator_v1
    public static readonly HashSet<int> DashboardIds = new()
    {
        761,777,793,7984,816,829,842,857,
        10,15,20,25,29,46,52,58,63,69,
        476,486,496,506,516,526,536,546,556,566,576,586,596,606,618,628,638,648,658,668,678,
        81,83,85,89,92,93,135,154,155,157,158,160,
        171,173,175,177,179,181,182,183,184,185,
        127,128,190,191,192,194,196,198,
        4327,4328,6972,6973,
        8409,8411,8413,8416,8418,8419,8420,8421,8422,
        887,888,889,890,891,
        996,999,1002,1004,1008,1011,1014,1016,1017,1020,1023,1026,1028,1029,
        1032,1035,1038,1040,1041,1044,1046,1055,1064,1067,
        1,2,39,40
    };
}

#region MAIN_PROGRAM
// ==============================
// Program
// ==============================

public static class Program
{
    public static async Task Main()
    {
        // Standalone HTTP probe for the aquadat2 AD/ADFS login flow — does not boot the engine.
        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-trans", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2TransProbe.RunAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-e2e", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Aquadat2E2EProbe.RunAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-read", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2TransReader.RunProbeAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-guess", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2ReadGuessProbe.RunAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-data", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2DataProbe.RunAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-remark-cds", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2RemarkCollector.RunCdsRemarkProbeAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-remark", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2RemarkCollector.RunRemarkProbeAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-resolve", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2ReadCollector.RunResolveProbeAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-collect", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2ReadCollector.RunCollectProbeAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2-ingest", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2ReadCollector.RunIngestProbeAsync().ConfigureAwait(false);
            return;
        }

        if (Environment.GetCommandLineArgs().Any(a =>
                string.Equals(a, "--probe-aq2", StringComparison.OrdinalIgnoreCase)))
        {
            Environment.ExitCode = await Uroboros.Aquadat2LoginProbe.RunAsync().ConfigureAwait(false);
            return;
        }

        // Machine may use the Thai Buddhist calendar (พ.ศ.) → force ค.ศ. for the whole process before anything formats a date
        Uroboros.CalendarGuard.Ensure(Console.WriteLine);

        // Init stage from disk (persist across restarts)
        Uroboros.StageManager.Init(AppContext.BaseDirectory);

        // Migrate existing DB to add synced column if needed
        var _dbPath = Path.Combine(AppContext.BaseDirectory, "data.db");
        AQtable.MigrateAddSyncedColumn(_dbPath);

        var ctx = new EngineContext
        {
            Log = new ConsoleLogger(),
            Db = new NullDbService(),
            Clock = new SystemClock()
        };

        var gate = new StageGate(startPaused: true);
        Scheduler? sched = null; // assigned before any factory is invoked

        // NEW: health + nextRun
        var health = new TaskHealthTracker();
        var nextRun = new NextRunTracker();
        var wayfarer = WayfarerIntegration.LoadFromAppSettings(AppContext.BaseDirectory, ctx.Log);

        // registry
        var reg = new TaskRegistry();
        reg.Register("tps.refresh", () => new TpsRefreshTask());
        reg.Register("dps.refresh", () => new DpsRefreshTask());
        reg.Register("rws1.refresh", () => new Rwp1RefreshTask());
        reg.Register("rws2.refresh", () => new Rwp2RefreshTask());
        reg.Register("chem1.refresh", () => new Chem1RefreshTask());
        reg.Register("chem2.refresh", () => new Chem2RefreshTask());
        reg.Register("branch.refresh", () => new BranchDataRefreshTask());
        reg.Register("rcv38.refresh", () => new Rcv38RefreshTask());
        reg.Register("ptc.query.once", () => new PtcQueryOnceTask());
        reg.Register("onlinelab.query", () => new OnlineLabV2Task());
        reg.Register("Aquadat.ping", () => new AquadatPingTask());
        reg.Register("Aquadat.refresh", () => new AquadatQueryTask());
        reg.Register("AquadatFWS.refresh", () => new AquadatFwsQueryTask());
        reg.Register("Operator.refresh", () => new OperatorQueryTask());
        reg.Register("DB_upload.refresh", () => new DbUploadTask());
        reg.Register("DB_download.refresh", () => new DbDownloadTask(gate, sched!));
        reg.Register("MDB_upload.refresh", () => new MdbUploadTask());
        reg.Register("MDB_download.refresh", () => new MdbDownloadTask());
        reg.Register("LAB.import.daily", () => new LabImportTask());
        reg.Register("metric.history.sample", () => new MetricHistorySampleTask());
        reg.Register("Alarm.warmup", () => new AlarmWarmupTask());
        reg.Register("alarm.eval", () => new AlarmEvalTask());
        reg.Register("eventclass.sync", () => new EventClassSyncTask());
        reg.Register(CbRunnerTask.TaskName, () => new CbRunnerTask());
        reg.Register(LabVentureDailyReportTask.TaskName, () => new LabVentureDailyReportTask());
        reg.Register(WayfarerConstants.TaskName, () => new WayfarerPmCollectTask(wayfarer));

        // NEW: config store/service
        var adminDb = Path.Combine(AppContext.BaseDirectory, "engine_admin.db");
        var store = new SqliteTaskSettingsStore(adminDb);
        var cfgSvc = new TaskConfigService(store);

        // Catalog for trigger loop + defaults (ms)
        var catalog = new List<(string Name, Func<IEngineTask> Factory, int DefaultIntervalMs)>
        {
            ("ptc.query.once", () => new PtcQueryOnceTask(), 30000),
            ("tps.refresh", () => new TpsRefreshTask(), 5000),
            ("dps.refresh", () => new DpsRefreshTask(), 5000),
            ("rws1.refresh", () => new Rwp1RefreshTask(), 5000),
            ("rws2.refresh", () => new Rwp2RefreshTask(), 5000),
            ("chem1.refresh", () => new Chem1RefreshTask(), 5000),
            ("chem2.refresh", () => new Chem2RefreshTask(), 5000),
            ("branch.refresh", () => new BranchDataRefreshTask(), 5000),
            ("rcv38.refresh", () => new Rcv38RefreshTask(), 5000),
            ("onlinelab.query", () => new OnlineLabV2Task(), 5000),
            ("Aquadat.ping", () => new AquadatPingTask(), 60000),           // ping ทุก 60s
            ("Aquadat.refresh", () => new AquadatQueryTask(), 30000),      // default ปลอดภัยขึ้น
            ("AquadatFWS.refresh", () => new AquadatFwsQueryTask(), 30000),// 5 นาที
            ("Operator.refresh", () => new OperatorQueryTask(), 1_800_000), // 30 นาที
            ("DB_upload.refresh", () => new DbUploadTask(), 30000),
            ("MDB_upload.refresh", () => new MdbUploadTask(), 30000),
            ("DB_download.refresh", (Func<IEngineTask>)(() => new DbDownloadTask(gate, sched!)), 30000),
            ("MDB_download.refresh", () => new MdbDownloadTask(), 30000),
            ("LAB.import.daily", () => new LabImportTask(), 30000), // 24 ชม.
            ("metric.history.sample", () => new MetricHistorySampleTask(), 60000), // snapshot metrics_current -> history.db ทุก 60s (= alarm_rules mode.interval_sec)
            ("Alarm.warmup", () => new AlarmWarmupTask(), 30000),   // FSNL -> SYNC (alarm_mode)
            ("alarm.eval", () => new AlarmEvalTask(), 60000),       // eval rules + publish level-based state
            ("eventclass.sync", () => new EventClassSyncTask(), 120000), // pull Event Class จาก LabVenture
            (CbRunnerTask.TaskName, () => new CbRunnerTask(), CbRunnerTask.DefaultIntervalMs), // connector box: input → window → detector (RAM) → checker → case → sink
            (LabVentureDailyReportTask.TaskName, () => new LabVentureDailyReportTask(), LabVentureDailyReportTask.DefaultIntervalMs), // β รายงานประจำวัน LabVenture: ตั้งแต่ 00:05 รันเมื่อ N-1 ยังไม่มีใน DB LabVenture (retry ทุก tick)
            (WayfarerConstants.TaskName, () => new WayfarerPmCollectTask(wayfarer), WayfarerConstants.DefaultIntervalMs)
        };

        using var stopCts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) => { e.Cancel = true; stopCts.Cancel(); };

        await wayfarer.EnsureSchedulerTaskRowAsync(Path.Combine(AppContext.BaseDirectory, "data.db"), stopCts.Token);

        // init config (seed defaults if missing) + publish snapshot
        await cfgSvc.InitializeAsync(
            defaults: catalog.Select(x => (x.Name, x.DefaultIntervalMs)),
            ct: stopCts.Token);

        // Aquadat version switch: persisted in engine_admin.db, flipped at runtime via the admin API
        // (POST /admin/aquadat/version). Falls back to env AQUADAT_VERSION / default when unset.
        var appSettings = new Uroboros.SqliteAppSettingsStore(adminDb);
        await appSettings.EnsureInitAsync(stopCts.Token);
        int? persistedAqVer = int.TryParse(
            await appSettings.GetAsync("aquadat_version", stopCts.Token), out var _pv) && (_pv == 1 || _pv == 2)
            ? _pv : (int?)null;
        Uroboros.AquadatProfile.InitRuntime(
            persistedAqVer,
            (v, by, ct) => appSettings.SetAsync("aquadat_version", v == 0 ? null : v.ToString(CultureInfo.InvariantCulture), by, ct));
        Console.WriteLine($"[AQUADAT] version={(int)Uroboros.AquadatProfile.Current} (source={Uroboros.AquadatProfile.Source})");

        // Scheduler with per-task gate (enabled)
        sched = new Scheduler(
            ctx,
            maxConcurrency: 20,
            gate: gate,
            isTaskEnabled: name => cfgSvc.Snapshot().IsEnabled(name),
            health: health
        );

        var schedTask = sched.RunLoopAsync(stopCts.Token);

        // Web listener
        var _aq = new AqFastApiReal();
        var httpPrefix = Environment.GetEnvironmentVariable("UROBOROS_HTTP_PREFIX");
        if (string.IsNullOrWhiteSpace(httpPrefix))
            httpPrefix = "http://+:8888/";

        // Sequential "start all loops" (MHxView / AdminPage / boot autostart)
        var sequencer = new StartupSequencer(
            ctx.Log, sched, gate,
            catalog.Select(x => (x.Name, x.Factory)).ToList(),
            isEnabled: name => cfgSvc.Snapshot().IsEnabled(name),
            timeoutOverrideMs: name => cfgSvc.Snapshot().GetTimeoutOverrideMs(name),
            appStop: stopCts.Token);

        var http = new WebListener(ctx, sched, gate, reg, _aq, cfgSvc, health, nextRun, wayfarer, httpPrefix)
        {
            Sequencer = sequencer
        };
        var httpTask = http.RunAsync(stopCts.Token);

        // Trigger loop (Keep phase + hot config)
        var triggerTask = TriggerLoop.RunAsync(ctx, sched, gate, cfgSvc, nextRun, catalog, stopCts.Token);

        // Boot autostart: START_FULLSCALE_LOCALHOST.ps1 sets UROBOROS_AUTOSTART_SEQUENCE=1
        if (IsTruthy(Environment.GetEnvironmentVariable("UROBOROS_AUTOSTART_SEQUENCE")))
        {
            var delayMs = int.TryParse(Environment.GetEnvironmentVariable("UROBOROS_AUTOSTART_DELAY_MS"), out var d) && d >= 0 ? d : 15000;
            ctx.Log.Info($"[MAIN] Autostart sequence in {delayMs} ms");
            _ = Task.Run(async () =>
            {
                try
                {
                    await Task.Delay(delayMs, stopCts.Token).ConfigureAwait(false);
                    sequencer.Start("boot");
                }
                catch (OperationCanceledException) { }
                catch (Exception ex) { ctx.Log.Error(ex, "[MAIN] Autostart sequence failed"); }
            });
        }

        static bool IsTruthy(string? v) =>
            v is not null && (v.Trim() == "1" || v.Trim().Equals("true", StringComparison.OrdinalIgnoreCase) || v.Trim().Equals("yes", StringComparison.OrdinalIgnoreCase));

        ctx.Log.Info("[MAIN] Started. Ctrl+C to stop.");

        try
        {
            await Task.WhenAll(schedTask, httpTask, triggerTask);
        }
        catch (OperationCanceledException) { }

        ctx.Log.Info("[MAIN] Stopped.");
    }
}


#endregion
