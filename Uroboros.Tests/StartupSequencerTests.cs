using System.Collections.Concurrent;
using Xunit;

public sealed class StartupSequencerTests
{
    private static EngineContext MakeCtx() => new EngineContext
    {
        Log = new NullLogger(),
        Db = new NullDbService(),
        Clock = new SystemClock()
    };

    private sealed class Probe
    {
        public readonly ConcurrentQueue<string> Order = new();
        public int Active;
        public int MaxActive;
    }

    private sealed class FakeTask : IEngineTask
    {
        private readonly Probe _probe;
        private readonly int _ms;
        private readonly bool _fail;
        public FakeTask(string name, Probe probe, int ms = 30, bool fail = false, TimeSpan? timeout = null)
        {
            _probe = probe; _ms = ms; _fail = fail;
            Spec = new TaskSpec(name, "test", Timeout: timeout);
        }
        public TaskSpec Spec { get; }
        public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
        {
            var now = Interlocked.Increment(ref _probe.Active);
            int seen;
            while ((seen = _probe.MaxActive) < now && Interlocked.CompareExchange(ref _probe.MaxActive, now, seen) != seen) { }
            _probe.Order.Enqueue(Spec.Name);
            try
            {
                await Task.Delay(_ms, ct);
                if (_fail) throw new InvalidOperationException("boom");
            }
            finally { Interlocked.Decrement(ref _probe.Active); }
        }
    }

    private sealed class NullLogger : ILogger
    {
        public void Info(string msg) { }
        public void Warn(string msg) { }
        public void Error(Exception ex, string msg) { }
    }

    private sealed record Harness(StartupSequencer Seq, StageGate Gate, Probe Probe, CancellationTokenSource Cts) : IDisposable
    {
        public void Dispose() { Cts.Cancel(); Cts.Dispose(); }
    }

    private static Harness Build(
        IEnumerable<(string Name, Func<Probe, IEngineTask> Make)> tasks,
        Func<string, bool>? isEnabled = null,
        Func<string, int?>? timeoutOverride = null)
    {
        var probe = new Probe();
        var gate = new StageGate(startPaused: true);
        var enabled = isEnabled ?? (_ => true);
        var sched = new Scheduler(MakeCtx(), maxConcurrency: 20, gate, isTaskEnabled: enabled);
        var cts = new CancellationTokenSource();
        _ = sched.RunLoopAsync(cts.Token);

        var catalog = tasks.Select(t => (t.Name, (Func<IEngineTask>)(() => t.Make(probe)))).ToList();
        var seq = new StartupSequencer(new NullLogger(), sched, gate, catalog, enabled,
            timeoutOverride ?? (_ => null), defaultTimeout: TimeSpan.FromSeconds(5), appStop: cts.Token);
        return new Harness(seq, gate, probe, cts);
    }

    private static (string, Func<Probe, IEngineTask>) T(string name, int ms = 30, bool fail = false)
        => (name, p => new FakeTask(name, p, ms, fail));

    [Fact]
    public async Task Runs_AquadatPing_First_Then_Catalog_Order()
    {
        using var h = Build(new[] { T("a"), T("b"), T("Aquadat.ping"), T("c") });
        var (started, _, done) = h.Seq.Start("test");
        Assert.True(started);
        await done;

        Assert.Equal(new[] { "Aquadat.ping", "a", "b", "c" }, h.Probe.Order.ToArray());
        Assert.Equal("completed", h.Seq.GetStatus().State);
    }

    [Fact]
    public async Task Runs_One_At_A_Time()
    {
        using var h = Build(new[] { T("a", 60), T("b", 60), T("c", 60) });
        await h.Seq.Start("test").Completion;
        Assert.Equal(1, h.Probe.MaxActive);
    }

    [Fact]
    public async Task Skips_Disabled_Tasks()
    {
        using var h = Build(new[] { T("a"), T("off"), T("b") }, isEnabled: n => n != "off");
        await h.Seq.Start("test").Completion;

        Assert.Equal(new[] { "a", "b" }, h.Probe.Order.ToArray());
        var steps = h.Seq.GetStatus().Steps;
        Assert.Equal("skipped", steps.Single(s => s.Name == "off").Status);
        Assert.All(steps.Where(s => s.Name != "off"), s => Assert.Equal("ok", s.Status));
    }

    [Fact]
    public async Task Failure_And_Timeout_Do_Not_Stop_Sequence()
    {
        using var h = Build(
            new[] { T("bad", fail: true), T("slow", ms: 5000), T("good") },
            timeoutOverride: n => n == "slow" ? 200 : null);
        await h.Seq.Start("test").Completion;

        var st = h.Seq.GetStatus();
        Assert.Equal("completed_with_errors", st.State);
        Assert.Equal("fail", st.Steps.Single(s => s.Name == "bad").Status);
        Assert.Equal("timeout", st.Steps.Single(s => s.Name == "slow").Status);
        Assert.Equal("ok", st.Steps.Single(s => s.Name == "good").Status);
    }

    [Fact]
    public async Task Resumes_Gate_With_Epoch_When_Completed()
    {
        using var h = Build(new[] { T("a") });
        var epoch0 = h.Gate.ResumeEpoch;
        Assert.True(h.Gate.IsPaused);

        await h.Seq.Start("test").Completion;

        Assert.False(h.Gate.IsPaused);
        Assert.Equal(epoch0 + 1, h.Gate.ResumeEpoch);
        Assert.False(h.Gate.LastResumeKick);
    }

    [Fact]
    public async Task Second_Start_While_Running_Is_Rejected()
    {
        using var h = Build(new[] { T("a", 300) });
        var first = h.Seq.Start("test");
        var second = h.Seq.Start("test");

        Assert.True(first.Started);
        Assert.False(second.Started);
        Assert.Equal(first.RunId, second.RunId);
        await first.Completion;
    }

    [Fact]
    public async Task Cancel_Stops_And_Leaves_Engine_Paused()
    {
        using var h = Build(new[] { T("a", 2000), T("b"), T("c") });
        var run = h.Seq.Start("test");
        await Task.Delay(100);
        Assert.True(h.Seq.Cancel());
        await run.Completion;

        var st = h.Seq.GetStatus();
        Assert.Equal("canceled", st.State);
        Assert.True(h.Gate.IsPaused);
        Assert.DoesNotContain("b", h.Probe.Order);
        Assert.All(st.Steps, s => Assert.Equal("canceled", s.Status));
    }

    [Fact]
    public void Resume_Kick_Bumps_Epoch()
    {
        var g = new StageGate(startPaused: true);
        g.Resume(kick: true);
        Assert.False(g.IsPaused);
        Assert.Equal(1, g.ResumeEpoch);
        Assert.True(g.LastResumeKick);

        g.Resume(); // legacy resume doesn't touch epoch
        Assert.Equal(1, g.ResumeEpoch);
    }
}
