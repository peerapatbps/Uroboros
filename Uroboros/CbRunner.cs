#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    // =====================================================================================
    // Connector box — runner (design 07 §8 step 8).
    // One engine task, every tick (~60 s):
    //   1. registry snapshot → boxes (rebuilt only when the registry rev changes)
    //   2. input box reads the PV of every enabled param's signals → upsert into ev_signal_window
    //      (keyed by signal + ts, older rows pruned → disk sees ~1 row per signal per minute)
    //   3. detector state lives in RAM; only points newer than the state's last ts are stepped
    //      (the detector itself ignores ts ≤ last). No baseline → seed from ev_signal_window
    //      (restart) or else from the series source (aq2_series)
    //   4. trigger → checker.Ingest → ev_* (disk only on events) → sink
    //   5. checker.CheckDue (verdicts + case box) → sink; open cases past case_timeout_sec → closed → sink
    // Nothing plant-specific lives here: what to read, how to judge and where to send all come from cb_*.
    // =====================================================================================

    // ------------------------------------------------------------------ window store

    /// <summary>
    /// Rolling per-signal window of recent input values (scaled, signal units). Rows are keyed by
    /// (signal code, ts): a source that returns old + new points rewrites nothing that did not change.
    /// Codes, not ids, because a registry import may renumber rows.
    /// </summary>
    public sealed class CbWindowStore
    {
        private readonly string _dbPath;

        public CbWindowStore(string dbPath) => _dbPath = dbPath;

        internal const string Ddl = @"
CREATE TABLE IF NOT EXISTS ev_signal_window (
  signal TEXT    NOT NULL,
  t      INTEGER NOT NULL,
  value  REAL    NOT NULL,
  PRIMARY KEY (signal, t)
) WITHOUT ROWID;
";

        private SqliteConnection Open()
        {
            var dir = Path.GetDirectoryName(Path.GetFullPath(_dbPath));
            if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);
            var c = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = _dbPath,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Pooling = false,
            }.ToString());
            c.Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "PRAGMA busy_timeout = 3000;";
            cmd.ExecuteNonQuery();
            return c;
        }

        public void EnsureSchema()
        {
            using var c = Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = Ddl;
            cmd.ExecuteNonQuery();
        }

        /// <summary>
        /// Upsert points and keep only the newest <c>keep[signal]</c> rows of each touched signal, in one transaction.
        /// Returns rows actually inserted or changed.
        /// </summary>
        public int Upsert(IEnumerable<(string Signal, ValuePoint P)> points, IReadOnlyDictionary<string, int> keep)
        {
            var list = points.Where(x => double.IsFinite(x.P.Value)).ToList();
            if (list.Count == 0) return 0;
            using var c = Open();
            using var tx = c.BeginTransaction();
            var n = 0;
            using (var cmd = c.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = @"INSERT INTO ev_signal_window(signal, t, value) VALUES ($s, $t, $v)
ON CONFLICT(signal, t) DO UPDATE SET value = excluded.value WHERE value <> excluded.value;";
                var ps = cmd.Parameters.Add("$s", SqliteType.Text);
                var pt = cmd.Parameters.Add("$t", SqliteType.Integer);
                var pv = cmd.Parameters.Add("$v", SqliteType.Real);
                foreach (var (s, p) in list)
                {
                    ps.Value = s;
                    pt.Value = p.T.ToUnixTimeMilliseconds();
                    pv.Value = p.Value;
                    n += cmd.ExecuteNonQuery();
                }
            }
            using (var del = c.CreateCommand())
            {
                del.Transaction = tx;
                del.CommandText = @"DELETE FROM ev_signal_window WHERE signal = $s AND t <
  (SELECT t FROM ev_signal_window WHERE signal = $s ORDER BY t DESC LIMIT 1 OFFSET $off);";
                var ps = del.Parameters.Add("$s", SqliteType.Text);
                var po = del.Parameters.Add("$off", SqliteType.Integer);
                foreach (var s in list.Select(x => x.Signal).Distinct(StringComparer.Ordinal))
                {
                    if (!keep.TryGetValue(s, out var k) || k < 1) continue;
                    ps.Value = s;
                    po.Value = k - 1;
                    del.ExecuteNonQuery();
                }
            }
            tx.Commit();
            return n;
        }

        /// <summary>Newest <paramref name="n"/> points of a signal, oldest first.</summary>
        public List<ValuePoint> Load(string signal, int n)
        {
            using var c = Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "SELECT t, value FROM ev_signal_window WHERE signal = $s ORDER BY t DESC LIMIT $n;";
            cmd.Parameters.AddWithValue("$s", signal);
            cmd.Parameters.AddWithValue("$n", Math.Max(0, n));
            var outp = new List<ValuePoint>();
            using var r = cmd.ExecuteReader();
            while (r.Read()) outp.Add(new ValuePoint(DateTimeOffset.FromUnixTimeMilliseconds(r.GetInt64(0)), r.GetDouble(1)));
            outp.Reverse();
            return outp;
        }

        public int Count(string signal)
        {
            using var c = Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "SELECT COUNT(*) FROM ev_signal_window WHERE signal = $s;";
            cmd.Parameters.AddWithValue("$s", signal);
            return Convert.ToInt32(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        public int Clear(string signal)
        {
            using var c = Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "DELETE FROM ev_signal_window WHERE signal = $s;";
            cmd.Parameters.AddWithValue("$s", signal);
            return cmd.ExecuteNonQuery();
        }

        /// <summary>Drop windows of signals no enabled param uses any more.</summary>
        public int DeleteExcept(IReadOnlyCollection<string> signals)
        {
            using var c = Open();
            using var cmd = c.CreateCommand();
            if (signals.Count == 0)
            {
                cmd.CommandText = "DELETE FROM ev_signal_window;";
                return cmd.ExecuteNonQuery();
            }
            var names = signals.Select((s, i) => { cmd.Parameters.AddWithValue("$s" + i.ToString(CultureInfo.InvariantCulture), s); return "$s" + i.ToString(CultureInfo.InvariantCulture); });
            cmd.CommandText = "DELETE FROM ev_signal_window WHERE signal NOT IN (" + string.Join(",", names) + ");";
            return cmd.ExecuteNonQuery();
        }
    }

    // ------------------------------------------------------------------ sink box

    /// <summary>What the runner hands a sink. Kind: trigger | verdict | retry | case_timeout.</summary>
    public sealed record CbSinkMessage(string Kind, string Param, DateTimeOffset T, string? Status, string? Severity,
                                       string? Rule, string? Cause, string? CaseResult, long? EventId, long? CaseId, string Text,
                                       CbVerdict? Verdict = null, double? Pv = null, string? Unit = null, bool Test = false);

    public interface ICbSink
    {
        string SlotType { get; }
        void Emit(CbSinkMessage m, ILogger log);
    }

    /// <summary>log_only: shadow mode, one log line per message at the configured level.</summary>
    public sealed class LogOnlySink : ICbSink
    {
        public const string SlotTypeCode = "log_only";
        public string SlotType => SlotTypeCode;
        public string Level { get; }

        public LogOnlySink(string level) => Level = level;

        public void Emit(CbSinkMessage m, ILogger log)
        {
            var line = "[CB:" + Level + "] " + m.Text;
            if (Level == "warn") log.Warn(line);
            else log.Info(line);
        }
    }

    /// <summary>cb_sink slot type code → class. Adding a sink = one class + one line + one cb_slot_type row.</summary>
    public static class CbSinkFactory
    {
        private static readonly Dictionary<string, Func<JsonElement, ICbSink>> Map = new(StringComparer.Ordinal)
        {
            [LogOnlySink.SlotTypeCode] = p => new LogOnlySink(
                p.TryGetProperty("level", out var l) && l.ValueKind == JsonValueKind.String ? l.GetString()! : "info"),
            [AlarmFeedSink.SlotTypeCode] = AlarmFeedSink.FromParams,
        };

        public static IReadOnlyCollection<string> SupportedSlotTypes => Map.Keys;

        public static ICbSink Create(string slotTypeCode, string paramsJson)
        {
            if (!Map.TryGetValue(slotTypeCode, out var f))
                throw new NotSupportedException(string.Format(CultureInfo.InvariantCulture,
                    "sink slot type '{0}' has no implementation (supported: {1})", slotTypeCode, string.Join(", ", Map.Keys)));
            using var d = JsonDocument.Parse(paramsJson);
            return f(d.RootElement.Clone());
        }
    }

    // ------------------------------------------------------------------ runner

    public sealed record CbTickResult(
        string? Rev, bool Rebuilt, int Params, int Read, int ReadErrors, int Written, int Seeded, int Steps,
        int Triggers, int Verdicts, int Retries, int TimedOut, IReadOnlyList<string> Errors)
    {
        public string Summary() => string.Format(CultureInfo.InvariantCulture,
            "params={0} read={1} read_err={2} written={3} seeded={4} steps={5} triggers={6} verdicts={7} retries={8} timeout_closed={9} errors={10}{11}",
            Params, Read, ReadErrors, Written, Seeded, Steps, Triggers, Verdicts, Retries, TimedOut, Errors.Count,
            Rebuilt ? " (rebuilt rev=" + Rev + ")" : "");

        /// <summary>Params to run but not one signal could be read (source down / off-site) → the task run counts as failed.</summary>
        public bool IsTotalReadFailure => Params > 0 && Read == 0 && ReadErrors > 0;
    }

    /// <summary>
    /// Connector box runner. Holds the boxes and the detectors' RAM state between ticks. One tick at a time
    /// (the engine task runs with DropIfRunning; TickAsync also serialises itself).
    /// </summary>
    public sealed class CbRunner
    {
        /// <summary>Rows kept per signal in ev_signal_window = this × the largest SeedCount using it.</summary>
        public const int WindowKeepFactor = 2;
        /// <summary>After a failed remote seed, wait this long before asking the series source again.</summary>
        public static readonly TimeSpan SeedRetryAfter = TimeSpan.FromMinutes(5);
        /// <summary>Remote seeds stop for this tick once this much time has been spent on them.</summary>
        public static readonly TimeSpan SeedBudget = TimeSpan.FromSeconds(20);

        private sealed class DetState
        {
            public required string Key;          // detector slot + params + signal source/tag/scale
            public required object State;
            public bool NeedsSeed = true;
            public DateTimeOffset NextRemoteSeedAt = DateTimeOffset.MinValue;
        }

        private sealed record RunParam(CbParamRow Param, ITriggerDetector Detector, string DetectorKey, ICbSink Sink,
                                       IReadOnlyList<CbSignalRow> Signals);

        private sealed class Built
        {
            public required string Rev;
            public required CbRegistrySnapshot S;
            public required CbInputBox Input;
            public required CbChecker Checker;
            public required CbCaseBox Cases;
            public required List<RunParam> Params;
            public required Dictionary<string, int> Keep;
            public required List<string> BuildErrors;
        }

        private readonly CbRegistryStore _reg;
        private readonly CbRuntimeStore _rt;
        private readonly CbWindowStore _win;
        private readonly CbSourceContext _ctx;
        private readonly CbMonitorBoard _board;
        private readonly Func<DateTimeOffset> _now;
        private readonly SemaphoreSlim _gate = new(1, 1);
        private readonly Dictionary<(string Param, string Signal), DetState> _det = new();
        private Built? _b;
        private string? _failedRev;

        public CbRunner(CbRegistryStore registry, CbRuntimeStore runtime, CbWindowStore window, CbSourceContext? ctx = null,
                        CbMonitorBoard? board = null, Func<DateTimeOffset>? now = null)
        {
            _reg = registry;
            _rt = runtime;
            _win = window;
            _ctx = ctx ?? new CbSourceContext();
            _board = board ?? CbMonitorBoard.Shared;
            _now = now ?? (() => DateTimeOffset.UtcNow);
        }

        public void EnsureSchema()
        {
            _reg.EnsureSchema();
            _rt.EnsureSchema();
            _win.EnsureSchema();
        }

        /// <summary>Detector phase per (param, signal) for diagnostics/tests: "SEED" (no baseline) or "SYNC".</summary>
        public string? PhaseOf(string param, string signal)
            => _det.TryGetValue((param, signal), out var d) ? (d.NeedsSeed ? "SEED" : "SYNC") : null;

        // -------------------------------------------------------------- build

        private Built? EnsureBuilt(ILogger log, List<string> errors, out bool rebuilt)
        {
            rebuilt = false;
            var rev = CbApi.Rev(_reg.ExportJson());
            if (_b != null && _b.Rev == rev) return _b;
            if (_failedRev == rev) { errors.Add("registry rev " + rev + " failed to build (see earlier log); waiting for a config change"); return null; }

            Built b;
            try { b = Build(rev); }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _failedRev = rev;
                _b = null;
                log.Warn("[CB] build failed for rev " + rev + ": " + ex.Message);
                errors.Add("build: " + ex.Message);
                return null;
            }

            // keep detector RAM state where nothing that shapes it changed; drop the rest
            var live = new HashSet<(string, string)>();
            foreach (var rp in b.Params)
                foreach (var sig in rp.Signals)
                {
                    var key = (rp.Param.Code, sig.Code);
                    live.Add(key);
                    var dk = rp.DetectorKey + "|" + SignalKey(sig, b.S);
                    if (_det.TryGetValue(key, out var old) && old.Key == dk) continue;
                    if (old != null) _win.Clear(sig.Code); // tag/scale/source changed → old values mean something else
                    _det[key] = new DetState { Key = dk, State = rp.Detector.NewState() };
                }
            foreach (var k in _det.Keys.Where(k => !live.Contains(k)).ToList()) _det.Remove(k);
            _win.DeleteExcept(b.Keep.Keys.ToList());

            foreach (var e in b.BuildErrors) log.Warn("[CB] " + e);
            if (b.Params.Count == 0)
                log.Info("[CB] registry has no runnable param (import config/cb_config.json via POST /api/cb/config/import)");
            _b = b;
            _failedRev = null;
            rebuilt = true;
            return b;
        }

        private static string SignalKey(CbSignalRow sig, CbRegistrySnapshot s)
        {
            var src = s.Sources.Single(x => x.Id == sig.SourceId);
            return src.Code + "|" + src.ParamsJson + "|" + sig.Tag + "|" + sig.Scale.ToString("R", CultureInfo.InvariantCulture);
        }

        private Built Build(string rev)
        {
            var s = _reg.Load();
            var input = new CbInputBox(s, _ctx);
            var cases = new CbCaseBox(s);
            var checker = new CbChecker(s, input, _rt, _now, cases);
            var slot = s.SlotTypes.ToDictionary(x => x.Id);
            var errors = new List<string>();
            var dets = new Dictionary<long, (ITriggerDetector D, string Key)>();
            var sinks = new Dictionary<long, ICbSink>();
            var runs = new List<RunParam>();
            var keep = new Dictionary<string, int>(StringComparer.Ordinal);

            foreach (var p in s.Params.Where(x => x.Enabled).OrderBy(x => x.Code, StringComparer.Ordinal))
            {
                try
                {
                    if (!dets.TryGetValue(p.DetectorId, out var d))
                    {
                        var row = s.Detectors.Single(x => x.Id == p.DetectorId);
                        var code = slot[row.SlotTypeId].Code;
                        d = (CbDetectorFactory.Create(code, row.ParamsJson), code + "|" + row.ParamsJson);
                        dets[p.DetectorId] = d;
                    }
                    if (!sinks.TryGetValue(p.SinkId, out var sink))
                    {
                        var row = s.Sinks.Single(x => x.Id == p.SinkId);
                        sink = CbSinkFactory.Create(slot[row.SlotTypeId].Code, row.ParamsJson);
                        sinks[p.SinkId] = sink;
                    }

                    List<CbSignalRow> sigs;
                    if (p.Scope == "equipment")
                        sigs = new() { s.Signals.Single(x => x.Id == p.PvSignalId) };
                    else
                    {
                        sigs = new();
                        foreach (var m in s.GroupMembers.Where(x => x.GroupId == p.GroupId).OrderBy(x => x.Position, StringComparer.Ordinal))
                        {
                            var sig = s.Signals.FirstOrDefault(x => x.EquipmentId == m.EquipmentId && x.Role == p.PvRole)
                                      ?? throw new InvalidOperationException($"group member {m.Position}: no signal with role '{p.PvRole}'");
                            sigs.Add(sig);
                        }
                        if (sigs.Count == 0) throw new InvalidOperationException("group has no members");
                    }

                    foreach (var sig in sigs)
                        keep[sig.Code] = Math.Max(keep.TryGetValue(sig.Code, out var k) ? k : 0, WindowKeepFactor * d.D.SeedCount);
                    runs.Add(new RunParam(p, d.D, d.Key, sink, sigs));
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    errors.Add($"param {p.Code} skipped: {ex.Message}");
                }
            }

            return new Built
            {
                Rev = rev, S = s, Input = input, Checker = checker, Cases = cases,
                Params = runs, Keep = keep, BuildErrors = errors,
            };
        }

        // -------------------------------------------------------------- tick

        public async Task<CbTickResult> TickAsync(ILogger log, CancellationToken ct)
        {
            await _gate.WaitAsync(ct).ConfigureAwait(false);
            try { return await TickCoreAsync(log, ct).ConfigureAwait(false); }
            finally { _gate.Release(); }
        }

        private async Task<CbTickResult> TickCoreAsync(ILogger log, CancellationToken ct)
        {
            var errors = new List<string>();
            var b = EnsureBuilt(log, errors, out var rebuilt);
            if (b is null || b.Params.Count == 0)
                return new CbTickResult(b?.Rev, rebuilt, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, errors);

            var now = _now();
            int read = 0, readErr = 0, seeded = 0, steps = 0, triggers = 0, verdicts = 0, retries = 0;

            // 1) read every signal once (a signal shared by two params is read once)
            b.Input.BeginPoll();
            var live = new Dictionary<string, ValuePoint>(StringComparer.Ordinal);
            foreach (var sig in b.Params.SelectMany(p => p.Signals).DistinctBy(x => x.Code))
            {
                try
                {
                    var p = await b.Input.ReadAsync(sig.Code, now, ct).ConfigureAwait(false);
                    if (p is null) { readErr++; errors.Add($"read {sig.Code}: {b.Input.LastError(sig.Code)}"); continue; }
                    live[sig.Code] = p;
                    read++;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    readErr++;
                    errors.Add($"read {sig.Code}: {ex.Message}");
                }
            }

            // test mode (CbTestOverlay): a fake value replaces the read one for the detector only, with a fresh time
            // every tick; it never reaches the window table or the monitor graph. Ended fakes → reseed from the window.
            var feed = new Dictionary<string, ValuePoint>(live, StringComparer.Ordinal);
            var test = new HashSet<string>(StringComparer.Ordinal);
            if (CbTestOverlay.Any)
                foreach (var sig in b.Params.SelectMany(p => p.Signals).DistinctBy(x => x.Code))
                    if (CbTestOverlay.Get(sig.Code, now) is { } fake)
                    {
                        test.Add(sig.Code);
                        feed[sig.Code] = new ValuePoint(now, fake.Value);
                    }
            var released = CbTestOverlay.TakeReleased();
            if (released.Count > 0)
                foreach (var (key, ds) in _det)
                    if (released.Contains(key.Signal)) ds.NeedsSeed = true;

            // 2) window table: upsert + prune (one transaction)
            var written = 0;
            // live = real reads only (the fakes are in feed): the window stays continuous through a test
            try { written = _win.Upsert(live.Select(kv => (kv.Key, kv.Value)), b.Keep); }
            catch (SqliteException ex) { errors.Add("window upsert: " + ex.Message); }

            // 3) detectors (RAM) → triggers → checker
            var seedClock = Stopwatch.StartNew();
            var remoteSeedFailed = false;
            foreach (var rp in b.Params)
                foreach (var sig in rp.Signals)
                {
                    if (!feed.TryGetValue(sig.Code, out var p)) continue;
                    var isTest = test.Contains(sig.Code);
                    var ds = _det[(rp.Param.Code, sig.Code)];
                    try
                    {
                        if (ds.NeedsSeed)
                        {
                            var allowRemote = !remoteSeedFailed && seedClock.Elapsed < SeedBudget && now >= ds.NextRemoteSeedAt;
                            var (state, from) = await TrySeedAsync(b, rp, sig, now, allowRemote, ct).ConfigureAwait(false);
                            if (state != null)
                            {
                                ds.State = state;
                                ds.NeedsSeed = false;
                                seeded++;
                                log.Info($"[CB] seeded {rp.Param.Code}/{sig.Code} from {from}");
                            }
                            else if (from != null)
                            {
                                ds.NextRemoteSeedAt = now + SeedRetryAfter;
                                remoteSeedFailed = true;
                                errors.Add($"seed {rp.Param.Code}/{sig.Code}: {from}");
                            }
                        }

                        var st = rp.Detector.Step(ds.State, p.T, p.Value);
                        ds.State = st.State;
                        ds.NeedsSeed = st.NeedsSeed;
                        if (st.Sample is { } sample && !isTest)
                        {
                            steps++;
                            _board.Publish(rp.Param.Code, sig.Code, sample);
                        }
                        if (st.Trigger is { } t)
                        {
                            triggers++;
                            var (_, eventId, merged) = await b.Checker.IngestAsync(rp.Param.Code, sig.Code, t, ct).ConfigureAwait(false);
                            if (isTest) CbTestOverlay.MarkEvent(eventId, now);
                            rp.Sink.Emit(new CbSinkMessage("trigger", rp.Param.Code, t.T, null, null, null, null, null, eventId, null,
                                string.Format(CultureInfo.InvariantCulture,
                                    "trigger {0}/{1} dir={2} before={3:0.###} at={4:0.###} z={5:0.##} sigma={6:0.###} event={7}{8}",
                                    rp.Param.Code, sig.Code, t.Dir, t.Before, t.At, t.Z, t.Sigma, eventId, merged ? " (merged)" : "")
                                    + (isTest ? " [TEST]" : "")) with { Test = isTest }, log);
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        errors.Add($"{rp.Param.Code}/{sig.Code}: {ex.Message}");
                    }
                }

            // 4) due checks (verdict + case action in one transaction) → sink
            try
            {
                foreach (var o in await b.Checker.CheckDueAsync(ct).ConfigureAwait(false))
                {
                    var e = _rt.GetEvent(o.EventId);
                    var rp = e is null ? null : b.Params.FirstOrDefault(x => x.Param.Id == e.ParamId);
                    if (o.Kind == "retry") retries++; else verdicts++;
                    if (e is null || rp is null) continue;
                    var v = o.Verdict;
                    rp.Sink.Emit(new CbSinkMessage(o.Kind, rp.Param.Code, e.T, v?.Status, v?.Severity, v?.RuleCode, v?.Cause,
                        o.Case?.Result, e.Id, o.Case?.CaseId,
                        string.Format(CultureInfo.InvariantCulture,
                            "{0} {1} event={2} dir={3} status={4} severity={5} rule={6}{7}{8}{9}",
                            o.Kind, rp.Param.Code, e.Id, e.Dir, v?.Status ?? "-", v?.Severity ?? "-", v?.RuleCode ?? "-",
                            v?.Cause is { } c ? " cause=\"" + c + "\"" : "",
                            o.Case is { } cs ? $" case={cs.Action}:{cs.Result}" + (cs.CaseId is { } id ? "#" + id.ToString(CultureInfo.InvariantCulture) : "") : "",
                            o.Note is { } n ? " (" + n + ")" : "")) with
                        {
                            Verdict = o.Kind == "verdict" ? v : null,
                            Test = CbTestOverlay.IsTestEvent(e.Id),
                            Pv = e.Pv,
                            Unit = rp.Signals.FirstOrDefault(x => x.Id == rp.Param.PvSignalId)?.Unit ?? rp.Signals.FirstOrDefault()?.Unit,
                        }, log);
                    // a test-mode event is not a plant event: ack it so it does not wait for a person
                    if (o.Kind == "verdict" && CbTestOverlay.IsTestEvent(e.Id)) _rt.Ack(e.Id, CbTestOverlay.AckBy);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                errors.Add("check: " + ex.Message);
            }

            // 5) case timeout
            var timedOut = 0;
            try
            {
                foreach (var c in b.Cases.CloseTimedOut(_rt, now))
                {
                    timedOut++;
                    var rp = b.Params.FirstOrDefault(x => x.Param.Id == c.ParamId);
                    rp?.Sink.Emit(new CbSinkMessage("case_timeout", rp.Param.Code, now, null, null, null, null, "timeout", null, c.Id,
                        string.Format(CultureInfo.InvariantCulture, "case_timeout {0} case={1} open_since={2}",
                            rp.Param.Code, c.Id, CbApi.Iso(c.TOpen))), log);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                errors.Add("case timeout: " + ex.Message);
            }

            return new CbTickResult(b.Rev, rebuilt, b.Params.Count, read, readErr, written, seeded, steps, triggers, verdicts,
                retries, timedOut, errors);
        }

        /// <summary>
        /// Baseline for a detector that has none: the newest continuous run of ev_signal_window (restart, no network)
        /// or else the series source. Returns (state, "window"|"series") on success, (null, reason) when the remote
        /// seed was tried and failed, (null, null) when nothing was tried (keep collecting live values).
        /// </summary>
        private async Task<(object? State, string? From)> TrySeedAsync(Built b, RunParam rp, CbSignalRow sig, DateTimeOffset now,
                                                                       bool allowRemote, CancellationToken ct)
        {
            var need = rp.Detector.SeedCount;
            var local = ContinuousTail(_win.Load(sig.Code, need), rp.Detector.MaxGap);
            if (local.Count >= need)
                return (rp.Detector.Seed(local.Select(x => x.Value).ToList(), local[^1].T), "window");

            if (!allowRemote) return (null, null);
            try
            {
                var remote = await b.Input.SeedAsync(sig.Code, now, ct).ConfigureAwait(false);
                if (remote.Count == 0) return (null, null); // no series path for this signal → live FSNL only
                _win.Upsert(remote.Select(x => (sig.Code, x)), b.Keep);
                var merged = ContinuousTail(_win.Load(sig.Code, need), rp.Detector.MaxGap);
                if (merged.Count < need)
                    return (null, string.Format(CultureInfo.InvariantCulture, "series gave {0} continuous points, need {1}", merged.Count, need));
                return (rp.Detector.Seed(merged.Select(x => x.Value).ToList(), merged[^1].T), "series");
            }
            catch (Exception ex) when (ex is HttpRequestException or InvalidDataException or JsonException or InvalidOperationException
                                       or ArgumentException || (ex is OperationCanceledException && !ct.IsCancellationRequested))
            {
                return (null, ex.Message);
            }
        }

        /// <summary>Newest points with no gap larger than <paramref name="maxGap"/> between neighbours (oldest first).</summary>
        public static List<ValuePoint> ContinuousTail(IReadOnlyList<ValuePoint> pts, TimeSpan maxGap)
        {
            var i = pts.Count - 1;
            while (i > 0 && pts[i].T - pts[i - 1].T <= maxGap) i--;
            return pts.Skip(Math.Max(0, i)).ToList();
        }
    }

    // ------------------------------------------------------------------ engine task

    /// <summary>cb.runner — one connector box tick (input → window table → detector RAM → checker → case → sink).</summary>
    public sealed class CbRunnerTask : IEngineTask
    {
        public const string TaskName = "cb.runner";
        public const int DefaultIntervalMs = 60000;

        /// <summary>End of the last tick (test mode waits for it after enqueueing cb.runner).</summary>
        public static DateTimeOffset? LastTickAt { get; private set; }

        private static readonly Lazy<CbRunner> Shared = new(() =>
        {
            var r = new CbRunner(
                new CbRegistryStore(MetricsDb.DbPath, CbRegistryStore.DefaultConfigDir),
                new CbRuntimeStore(MetricsDb.DbPath),
                new CbWindowStore(MetricsDb.DbPath));
            r.EnsureSchema();
            return r;
        });

        public TaskSpec Spec { get; } = new TaskSpec(
            Name: TaskName,
            Group: "CB",
            Priority: TaskPriority.Normal,
            Policy: RunPolicy.DropIfRunning,
            Timeout: TimeSpan.FromSeconds(55));

        public async Task ExecuteAsync(EngineContext ctx, CancellationToken ct)
        {
            var r = await Shared.Value.TickAsync(ctx.Log, ct).ConfigureAwait(false);
            ctx.Log.Info("[CB] " + r.Summary());
            foreach (var e in r.Errors.Take(10)) ctx.Log.Warn("[CB] " + e);
            if (r.Errors.Count > 10) ctx.Log.Warn($"[CB] … {r.Errors.Count - 10} more errors");

            // alarm_feed raised / expired something → publish now instead of waiting for alarm.eval's next tick
            CbAlarmBoard.Active(DateTimeOffset.UtcNow);
            if (CbAlarmBoard.Version > 0 && CbAlarmBoard.Version != AlarmPublisher.LastPublishedCbVersion
                && !await AlarmPublisher.PublishAsync(ctx.Log, ct).ConfigureAwait(false))
                ctx.Log.Warn("[CB] alarm feed publish failed (alarm.eval will retry on its next tick)");
            LastTickAt = DateTimeOffset.UtcNow;   // after the publish: what the room shows now matches this tick
            if (r.IsTotalReadFailure)
                throw new InvalidOperationException(
                    $"no signal could be read ({r.ReadErrors} read errors): {r.Errors.FirstOrDefault()}");
        }
    }
}
