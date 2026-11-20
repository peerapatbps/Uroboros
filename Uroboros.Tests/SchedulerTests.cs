using Xunit;

public sealed class SchedulerTests
{
    private static EngineContext MakeCtx() => new EngineContext
    {
        Log = new NullLogger(),
        Db = new NullDbService(),
        Clock = new SystemClock()
    };

    // ── TryEnqueue ────────────────────────────────────────────────

    [Fact]
    public void TryEnqueue_WhenGatePaused_ReturnsFalse()
    {
        var gate = new StageGate(startPaused: true);
        var sched = new Scheduler(MakeCtx(), 1, gate);
        var task = new StubTask("T");
        Assert.False(sched.TryEnqueue(task));
    }

    [Fact]
    public void TryEnqueue_WhenGateNotPaused_ReturnsTrue()
    {
        var gate = new StageGate();
        var sched = new Scheduler(MakeCtx(), 1, gate);
        var task = new StubTask("T");
        Assert.True(sched.TryEnqueue(task));
    }

    [Fact]
    public void TryEnqueueManual_WhenGatePaused_ReturnsTrue()
    {
        var gate = new StageGate(startPaused: true);
        var sched = new Scheduler(MakeCtx(), 1, gate);
        var task = new StubTask("T");
        // manual enqueue bypasses pause gate
        Assert.True(sched.TryEnqueueManual(task));
    }

    [Fact]
    public void TryEnqueue_WhenTaskDisabled_ReturnsFalse()
    {
        var gate = new StageGate();
        var sched = new Scheduler(MakeCtx(), 1, gate, isTaskEnabled: _ => false);
        var task = new StubTask("T");
        Assert.False(sched.TryEnqueue(task));
    }

    [Fact]
    public void TryEnqueue_WhenTaskEnabled_ReturnsTrue()
    {
        var gate = new StageGate();
        var sched = new Scheduler(MakeCtx(), 1, gate, isTaskEnabled: _ => true);
        var task = new StubTask("T");
        Assert.True(sched.TryEnqueue(task));
    }

    // ── Cancel ────────────────────────────────────────────────────

    [Fact]
    public void Cancel_UnknownId_ReturnsFalse()
    {
        var gate = new StageGate();
        var sched = new Scheduler(MakeCtx(), 1, gate);
        Assert.False(sched.Cancel(Guid.NewGuid()));
    }

    [Fact]
    public void CancelAll_WhenNothingRunning_ReturnsFalse()
    {
        var gate = new StageGate();
        var sched = new Scheduler(MakeCtx(), 1, gate);
        Assert.False(sched.CancelAll());
    }

    // ── SnapshotRunning ───────────────────────────────────────────

    [Fact]
    public void SnapshotRunning_Initially_Empty()
    {
        var gate = new StageGate();
        var sched = new Scheduler(MakeCtx(), 1, gate);
        Assert.Empty(sched.SnapshotRunning());
    }

    // ── DropIfRunning policy ──────────────────────────────────────

    [Fact]
    public void TryEnqueue_DropIfRunning_WhenNotRunning_Enqueues()
    {
        var gate = new StageGate();
        var sched = new Scheduler(MakeCtx(), 1, gate);
        var task = new StubTask("T", RunPolicy.DropIfRunning);
        Assert.True(sched.TryEnqueue(task));
    }

    // ── SkipIfRunning policy ──────────────────────────────────────

    [Fact]
    public void TryEnqueue_SkipIfRunning_WhenNotRunning_Enqueues()
    {
        var gate = new StageGate();
        var sched = new Scheduler(MakeCtx(), 1, gate);
        var task = new StubTask("T", RunPolicy.SkipIfRunning);
        Assert.True(sched.TryEnqueue(task));
    }

    // ── Outcome → health (admin page reads TaskHealthTracker) ─────

    private static async Task<(Scheduler.RunOutcome Outcome, TaskHealthTracker.Health Health)> RunOnce(IEngineTask task)
    {
        var health = new TaskHealthTracker();
        var sched = new Scheduler(MakeCtx(), 1, new StageGate(), health: health);
        using var stop = new CancellationTokenSource();
        var loop = sched.RunLoopAsync(stop.Token);
        var outcome = await sched.RunNowAsync(task, TimeSpan.FromSeconds(10), CancellationToken.None);
        stop.Cancel();
        try { await loop; } catch (OperationCanceledException) { }
        return (outcome, health.Get(task.Spec.Name));
    }

    [Fact]
    public async Task SpecTimeout_RecordsFail()
    {
        var (outcome, h) = await RunOnce(new FuncTask("T", TimeSpan.FromMilliseconds(200),
            ct => Task.Delay(Timeout.Infinite, ct)));

        Assert.Equal("timeout", outcome.Status);
        Assert.NotNull(h.LastFailAtUtc);
        Assert.Contains("timeout", h.LastError);
    }

    [Fact]
    public async Task InnerTimeout_NotOurCancel_RecordsFail()
    {
        // HttpClient.Timeout surfaces as TaskCanceledException while our token is not canceled
        var (outcome, h) = await RunOnce(new FuncTask("T", TimeSpan.FromSeconds(5),
            _ => throw new TaskCanceledException("HttpClient.Timeout of 20 seconds elapsing")));

        Assert.Equal("fail", outcome.Status);
        Assert.NotNull(h.LastFailAtUtc);
    }

    [Fact]
    public async Task Throwing_RecordsFail_AndOk_RecordsOk()
    {
        var (failOutcome, fh) = await RunOnce(new FuncTask("F", null, _ => throw new InvalidOperationException("boom")));
        Assert.Equal("fail", failOutcome.Status);
        Assert.Equal("boom", fh.LastError);

        var (okOutcome, oh) = await RunOnce(new FuncTask("O", null, _ => Task.CompletedTask));
        Assert.Equal("ok", okOutcome.Status);
        Assert.NotNull(oh.LastOkAtUtc);
        Assert.Null(oh.LastFailAtUtc);
    }

    // ── Helpers ───────────────────────────────────────────────────

    private sealed class FuncTask : IEngineTask
    {
        private readonly Func<CancellationToken, Task> _run;
        public TaskSpec Spec { get; }
        public FuncTask(string name, TimeSpan? timeout, Func<CancellationToken, Task> run)
        {
            _run = run;
            Spec = new TaskSpec(Name: name, Group: "TEST", Timeout: timeout);
        }
        public Task ExecuteAsync(EngineContext ctx, CancellationToken ct) => _run(ct);
    }

    private sealed class StubTask : IEngineTask
    {
        public TaskSpec Spec { get; }
        public StubTask(string name, RunPolicy policy = RunPolicy.Queue)
            => Spec = new TaskSpec(Name: name, Group: "TEST", Policy: policy);
        public Task ExecuteAsync(EngineContext ctx, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class NullLogger : ILogger
    {
        public void Info(string msg) { }
        public void Warn(string msg) { }
        public void Error(Exception ex, string msg) { }
    }
}
