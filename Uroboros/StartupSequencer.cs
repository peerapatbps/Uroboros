#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

// ==============================
// StartupSequencer: "Start all loops" — run every enabled task ONE AT A TIME, then resume the engine.
//
// Why: engine boots paused (StageGate startPaused:true). A plain resume only flips the flag, so each task
// waits a full interval before its first run. This runs them all once, in order, then hands over to TriggerLoop.
//
// Flow:
//   1) pause gate (TriggerLoop must not fire tasks while we sequence)
//   2) Aquadat.ping first (sets StageManager.Current that Aquadat/Operator tasks depend on), then catalog order
//   3) each enabled task -> Scheduler.RunNowAsync -> wait ok/fail/timeout -> next (failures don't stop the run)
//   4) gate.Resume(kick:false) -> TriggerLoop restarts every job a full interval from now
// Triggers: POST /admin/sequence/start (BellBeast MHxView / AdminPage) and boot autostart (UROBOROS_AUTOSTART_SEQUENCE=1).
// ==============================
public sealed class StartupSequencer
{
    public const string FirstTaskName = "Aquadat.ping";

    public sealed record Step(string Name, string Status, DateTimeOffset? StartedAtUtc, long? DurationMs, string? Error);

    public sealed record Status(
        string State,                 // idle | running | completed | completed_with_errors | canceled
        Guid? RunId,
        string? Source,
        DateTimeOffset? StartedAtUtc,
        DateTimeOffset? FinishedAtUtc,
        int CurrentIndex,
        int Total,
        IReadOnlyList<Step> Steps);

    private readonly ILogger _log;
    private readonly Scheduler _sched;
    private readonly StageGate _gate;
    private readonly IReadOnlyList<(string Name, Func<IEngineTask> Factory)> _catalog;
    private readonly Func<string, bool> _isEnabled;
    private readonly Func<string, int?> _timeoutOverrideMs;
    private readonly TimeSpan _defaultTimeout;
    private readonly CancellationToken _appStop;

    private readonly object _lock = new();
    private Status _status = new("idle", null, null, null, null, -1, 0, Array.Empty<Step>());
    private Step[] _steps = Array.Empty<Step>();
    private CancellationTokenSource? _runCts;

    public StartupSequencer(
        ILogger log,
        Scheduler sched,
        StageGate gate,
        IReadOnlyList<(string Name, Func<IEngineTask> Factory)> catalog,
        Func<string, bool> isEnabled,
        Func<string, int?> timeoutOverrideMs,
        TimeSpan? defaultTimeout = null,
        CancellationToken appStop = default)
    {
        _log = log ?? throw new ArgumentNullException(nameof(log));
        _sched = sched ?? throw new ArgumentNullException(nameof(sched));
        _gate = gate ?? throw new ArgumentNullException(nameof(gate));
        _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
        _isEnabled = isEnabled ?? throw new ArgumentNullException(nameof(isEnabled));
        _timeoutOverrideMs = timeoutOverrideMs ?? (_ => null);
        _defaultTimeout = defaultTimeout ?? TimeSpan.FromSeconds(120);
        _appStop = appStop;
    }

    public bool IsRunning
    {
        get { lock (_lock) return _status.State == "running"; }
    }

    public Status GetStatus()
    {
        lock (_lock) return _status with { Steps = _steps.ToArray() };
    }

    /// <summary>Start a run in the background. Returns (false, existing runId) if one is already running.</summary>
    public (bool Started, Guid RunId, Task Completion) Start(string source)
    {
        Guid runId;
        CancellationTokenSource cts;

        lock (_lock)
        {
            if (_status.State == "running")
                return (false, _status.RunId!.Value, Task.CompletedTask);

            runId = Guid.NewGuid();
            cts = CancellationTokenSource.CreateLinkedTokenSource(_appStop);
            _runCts = cts;

            var ordered = OrderedCatalog();
            _steps = ordered
                .Select(x => new Step(x.Name, _isEnabled(x.Name) ? "pending" : "skipped", null, null, null))
                .ToArray();

            _status = new Status("running", runId, string.IsNullOrWhiteSpace(source) ? "unknown" : source,
                DateTimeOffset.UtcNow, null, -1, _steps.Length, Array.Empty<Step>());
        }

        var completion = Task.Run(() => RunAsync(runId, cts.Token));
        return (true, runId, completion);
    }

    public bool Cancel()
    {
        lock (_lock)
        {
            if (_status.State != "running" || _runCts is null) return false;
            try { _runCts.Cancel(); } catch { }
            return true;
        }
    }

    private List<(string Name, Func<IEngineTask> Factory)> OrderedCatalog()
    {
        // FirstTaskName first, rest keep catalog order (stable)
        return _catalog
            .Select((x, i) => (x, i))
            .OrderBy(t => t.x.Name.Equals(FirstTaskName, StringComparison.OrdinalIgnoreCase) ? -1 : t.i)
            .Select(t => t.x)
            .ToList();
    }

    private async Task RunAsync(Guid runId, CancellationToken ct)
    {
        var src = GetStatus().Source;
        _log.Info($"[SEQ] start run={runId} source={src} tasks={_steps.Length}");

        // keep TriggerLoop quiet while we run tasks one by one
        _gate.Pause();

        var factories = OrderedCatalog().ToDictionary(x => x.Name, x => x.Factory, StringComparer.OrdinalIgnoreCase);
        var anyError = false;
        var canceled = false;

        for (int i = 0; i < _steps.Length; i++)
        {
            var name = _steps[i].Name;

            if (ct.IsCancellationRequested) { canceled = true; break; }

            // re-check enabled at run time (user may toggle while the sequence is running)
            if (_steps[i].Status == "skipped" || !_isEnabled(name))
            {
                SetStep(i, _steps[i] with { Status = "skipped" });
                continue;
            }

            var started = DateTimeOffset.UtcNow;
            SetStep(i, _steps[i] with { Status = "running", StartedAtUtc = started }, currentIndex: i);

            Scheduler.RunOutcome outcome;
            try
            {
                var task = factories[name]();
                var timeout = ResolveTimeout(name, task.Spec);
                outcome = await _sched.RunNowAsync(task, timeout, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                SetStep(i, _steps[i] with { Status = "canceled", DurationMs = Ms(started) });
                canceled = true;
                break;
            }
            catch (Exception ex)
            {
                outcome = new Scheduler.RunOutcome("fail", null, ex.Message);
            }

            var status = outcome.Status == "rejected" ? "skipped" : outcome.Status;
            if (status is "fail" or "timeout" or "canceled") anyError = true;

            SetStep(i, _steps[i] with { Status = status, DurationMs = outcome.DurationMs ?? Ms(started), Error = outcome.Error });
            _log.Info($"[SEQ] {i + 1}/{_steps.Length} {name} -> {status}{(outcome.Error is null ? "" : " (" + outcome.Error + ")")}");
        }

        string state;
        if (canceled)
        {
            // leave remaining as canceled; engine stays PAUSED (user can start again or resume from admin)
            lock (_lock)
            {
                for (int k = 0; k < _steps.Length; k++)
                    if (_steps[k].Status is "pending" or "running")
                        _steps[k] = _steps[k] with { Status = "canceled" };
            }
            state = "canceled";
        }
        else
        {
            // hand over to TriggerLoop: every job restarts a full interval from now (they all just ran)
            _gate.Resume(kick: false);
            state = anyError ? "completed_with_errors" : "completed";
        }

        lock (_lock)
        {
            _status = _status with { State = state, FinishedAtUtc = DateTimeOffset.UtcNow, CurrentIndex = -1 };
            _runCts?.Dispose();
            _runCts = null;
        }

        _log.Info($"[SEQ] end run={runId} state={state} paused={_gate.IsPaused}");
    }

    private TimeSpan ResolveTimeout(string name, TaskSpec spec)
    {
        var ov = _timeoutOverrideMs(name);
        if (ov is > 0) return TimeSpan.FromMilliseconds(ov.Value);
        // spec timeout is enforced by Scheduler; give it a little grace so its own outcome wins
        if (spec.Timeout is { } t && t > TimeSpan.Zero) return t + TimeSpan.FromSeconds(5);
        return _defaultTimeout;
    }

    private void SetStep(int i, Step step, int? currentIndex = null)
    {
        lock (_lock)
        {
            _steps[i] = step;
            if (currentIndex is { } ci) _status = _status with { CurrentIndex = ci };
        }
    }

    private static long Ms(DateTimeOffset since) => (long)(DateTimeOffset.UtcNow - since).TotalMilliseconds;
}
