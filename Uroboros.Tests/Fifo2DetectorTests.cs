#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using Uroboros;
using Xunit;
using Xunit.Abstractions;

namespace Uroboros.Tests
{
    public sealed class Fifo2DetectorTests
    {
        private static readonly TimeSpan Plant = TimeSpan.FromHours(7);
        private readonly ITestOutputHelper _out;

        public Fifo2DetectorTests(ITestOutputHelper output) => _out = output;

        // ---------------------------------------------------------------- fixture helpers

        private sealed record Row(DateTimeOffset Ts, double Value, double Center, double Sigma, double Eff,
                                  double Z, bool Outlier, bool Alarm);

        private static string FixtureDir => Path.Combine(AppContext.BaseDirectory, "Fixtures", "fifo2");

        private static JsonElement Meta()
        {
            using var d = JsonDocument.Parse(File.ReadAllText(Path.Combine(FixtureDir, "meta.json")));
            return d.RootElement.Clone();
        }

        public static IEnumerable<object[]> Tags()
            => Meta().GetProperty("tags").EnumerateObject().Select(p => new object[] { p.Name });

        private static DateTimeOffset Ts(string s)
            => new(DateTime.ParseExact(s, "yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture), Plant);

        private static double D(string s)
            => s.Length == 0 ? double.NaN : double.Parse(s, NumberStyles.Float, CultureInfo.InvariantCulture);

        /// <summary>Reads the fixture slice or a full replay_out CSV (columns located by header name).</summary>
        private static List<Row> ReadRows(string path)
        {
            var lines = File.ReadAllLines(path);
            var head = lines[0].TrimStart('﻿').Split(',');
            int C(string n) => Array.IndexOf(head, n);
            int ts = C("ts"), v = C("value"), c = C("center"), s = C("sigma"), e = C("eff_sigma"),
                z = C("z"), o = C("outlier"), a = C("alarm");
            return lines.Skip(1).Where(l => l.Length > 0).Select(l => l.Split(',')).Select(f => new Row(
                Ts(f[ts]), D(f[v]), D(f[c]), D(f[s]), D(f[e]), D(f[z]), f[o] == "True", f[a] == "True")).ToList();
        }

        private static Fifo2Detector Std(double? floor = null)
            => new(new Fifo2Params(K: 3, Window: 29, ForPolls: 2, SigmaFloor: floor, StaleSec: 180));

        private static void Close(double expected, double actual, string what)
        {
            var tol = 1e-9 * Math.Max(1, Math.Abs(expected));
            Assert.True(Math.Abs(expected - actual) <= tol, $"{what}: expected {expected:R}, got {actual:R}");
        }

        /// <summary>Steps rows[from..] and compares every output column; returns trigger count.</summary>
        private static int Compare(Fifo2Detector det, object st, List<Row> rows, int from, string tag)
        {
            var triggers = 0;
            for (var i = from; i < rows.Count; i++)
            {
                var r = rows[i];
                var step = det.Step(st, r.Ts, r.Value);
                st = step.State;
                var s = step.Sample!;
                var at = $"{tag} row {i} {r.Ts:yyyy-MM-dd HH:mm}";
                Assert.Equal("SYNC", s.Phase);
                Close(r.Center, s.Center, at + " center");
                Close(r.Sigma, s.Sigma, at + " sigma");
                Close(r.Eff, s.EffSigma, at + " eff_sigma");
                Close(r.Z, s.Z, at + " z");
                Assert.True(r.Outlier == s.Outlier, at + " outlier");
                Assert.True(r.Alarm == s.Alarm, at + " alarm");

                var onset = r.Alarm && (i == 0 || !rows[i - 1].Alarm);
                Assert.True(onset == (step.Trigger != null), at + " trigger");
                if (step.Trigger is { } t)
                {
                    triggers++;
                    Assert.Equal(r.Z >= 0 ? '+' : '-', t.Dir);
                    Assert.Equal(r.Ts, t.T);
                    Assert.Equal(r.Value, t.At);
                    Close(r.Center, t.Before, at + " trigger.before");
                }
            }
            return triggers;
        }

        // ---------------------------------------------------------------- parity with aq2_replay.py

        [Theory]
        [MemberData(nameof(Tags))]
        public void Seed_Delta_And_SigmaFloor_Match_Replay(string tag)
        {
            var m = Meta().GetProperty("tags").GetProperty(tag);
            var seed = m.GetProperty("seed").EnumerateArray().Select(x => x.GetDouble()).ToArray();
            Assert.Equal(30, seed.Length);

            Close(m.GetProperty("delta").GetDouble(), Fifo2Detector.Delta(seed), tag + " delta");
            var st = (Fifo2State)Std().Seed(seed);
            Close(m.GetProperty("sigma_floor").GetDouble(), st.SigmaFloor, tag + " sigma_floor");
            Assert.Equal(seed.Skip(1), st.H);
        }

        [Theory]
        [MemberData(nameof(Tags))]
        public void Slice_Matches_Replay_Row_By_Row(string tag)
        {
            var m = Meta().GetProperty("tags").GetProperty(tag);
            var rows = ReadRows(Path.Combine(FixtureDir, tag + ".csv"));
            Assert.Equal(600, rows.Count);

            // FIFO: after 29 rows the window is exactly those 29 values; row 28 is not an outlier → consec 0
            var det = Std(m.GetProperty("sigma_floor").GetDouble());
            var st = det.Seed(rows.Take(29).Select(r => r.Value).ToArray(), rows[28].Ts);
            var n = Compare(det, st, rows, 29, tag);

            Assert.Equal(m.GetProperty("slice_onsets").GetInt32(), n);
            if (tag == "Raw_Water_Flow")
                Assert.Contains(rows.Skip(29), r => r.Eff > r.Sigma); // slice exercises σ_floor
        }

        /// <summary>
        /// Whole replay run (≈10.7k rows per tag) from the gitignored tagdump/out/replay_out. Runs only on a
        /// machine that has the replay output; elsewhere it logs and returns.
        /// </summary>
        [Theory]
        [MemberData(nameof(Tags))]
        public void Full_Replay_Matches_When_Available(string tag)
        {
            string? dir = null;
            for (var d = new DirectoryInfo(AppContext.BaseDirectory); d != null && dir == null; d = d.Parent)
            {
                var p = Path.Combine(d.FullName, "Uroboros", "handoff", "Aquadat2", "tagdump", "out", "replay_out");
                if (Directory.Exists(p)) dir = p;
            }
            var file = dir is null ? null : Path.Combine(dir, tag + "_fifo2.csv");
            if (file is null || !File.Exists(file))
            {
                _out.WriteLine($"replay_out not found → full parity for {tag} not run");
                return;
            }

            var m = Meta().GetProperty("tags").GetProperty(tag);
            var rows = ReadRows(file);
            Assert.Equal(m.GetProperty("replay_rows").GetInt32(), rows.Count);

            var det = Std(); // σ_floor derived from the 30 seed values, exactly like the driver
            var seed = m.GetProperty("seed").EnumerateArray().Select(x => x.GetDouble()).ToArray();
            var st = det.Seed(seed, rows[0].Ts.AddMinutes(-1));
            var n = Compare(det, st, rows, 0, tag);
            Assert.Equal(m.GetProperty("replay_onsets").GetInt32(), n);
            _out.WriteLine($"{tag}: {rows.Count} rows, {n} onsets match");
        }

        // ---------------------------------------------------------------- behaviour

        private static readonly DateTimeOffset T0 = new(2026, 11, 26, 8, 0, 0, Plant);

        /// <summary>Flat baseline of 100 with σ_floor 1, so a jump to 110 is z = 10 on the first poll.</summary>
        private static (Fifo2Detector Det, object St) Flat(int forPolls = 2, int window = 20)
        {
            var det = new Fifo2Detector(new Fifo2Params(3, window, forPolls, SigmaFloor: 1.0, StaleSec: 180));
            return (det, det.Seed(Enumerable.Repeat(100.0, window).ToArray(), T0));
        }

        [Fact]
        public void Needs_ForPolls_Consecutive_Outliers_Then_Holds()
        {
            var (det, st) = Flat();
            var s1 = det.Step(st, T0.AddMinutes(1), 110);          // z=10, consec 1
            Assert.True(s1.Sample!.Outlier);
            Assert.False(s1.Sample.Alarm);
            Assert.Null(s1.Trigger);

            var s2 = det.Step(s1.State, T0.AddMinutes(2), 110);    // consec 2 → onset
            Assert.True(s2.Sample!.Alarm);
            Assert.NotNull(s2.Trigger);
            Assert.Equal('+', s2.Trigger!.Dir);
            Assert.Equal(110, s2.Trigger.At);

            // window is now 18×100 + 2×110 (mean 101, σ = 3): 140 is still an outlier → held, no new trigger
            var s3 = det.Step(s2.State, T0.AddMinutes(3), 140);
            Assert.True(s3.Sample!.Alarm);
            Assert.Null(s3.Trigger);

            // FIFO absorbs the step: a value near the new level is no longer an outlier → alarm drops
            var s4 = det.Step(s3.State, T0.AddMinutes(4), 115);
            Assert.False(s4.Sample!.Outlier);
            Assert.False(s4.Sample.Alarm);
        }

        [Fact]
        public void Single_Spike_Does_Not_Alarm_And_Down_Move_Is_Minus()
        {
            var (det, st) = Flat();
            var s1 = det.Step(st, T0.AddMinutes(1), 120);
            var s2 = det.Step(s1.State, T0.AddMinutes(2), 100);
            Assert.False(s2.Sample!.Alarm);
            Assert.Equal(0, ((Fifo2State)s2.State).Consec);

            var (det2, st2) = Flat(forPolls: 1);
            var d1 = det2.Step(st2, T0.AddMinutes(1), 80);
            Assert.Equal('-', d1.Trigger!.Dir);
        }

        [Fact]
        public void Suppress_Clears_Alarm_And_Counter_But_Window_Moves()
        {
            var (det, st) = Flat(window: 5);
            var s1 = det.Step(st, T0.AddMinutes(1), 110);
            var s2 = det.Step(s1.State, T0.AddMinutes(2), 110, suppress: true);
            var f = (Fifo2State)s2.State;
            Assert.False(s2.Sample!.Alarm);
            Assert.True(s2.Sample.Suppressed);
            Assert.Equal(0, f.Consec);
            Assert.Equal(new double[] { 100, 100, 100, 110, 110 }, f.H);
        }

        [Fact]
        public void NaN_And_Old_Timestamps_Are_Ignored()
        {
            var (det, st) = Flat();
            var a = det.Step(st, T0.AddMinutes(1), double.NaN);
            Assert.Null(a.Sample);
            Assert.Same(st, a.State);

            var b = det.Step(st, T0, 500); // same ts as the seed → last_ts did not move
            Assert.Null(b.Sample);
            Assert.Same(st, b.State);
        }

        [Fact]
        public void Stale_Gap_Returns_To_Fsnl_And_Reseeds_From_Live_Values()
        {
            var (det, st) = Flat(window: 5);
            var t = T0.AddMinutes(10); // 600 s > stale 180 s
            var s = det.Step(st, t, 100);
            Assert.Equal("FSNL", s.Sample!.Phase);
            Assert.True(s.NeedsSeed);
            Assert.False(((Fifo2State)s.State).Seeded);

            // window 5 → needs 6 values incl. the first one; the 6th poll seeds and is still FSNL
            for (var i = 1; i <= 5; i++)
            {
                s = det.Step(s.State, t.AddMinutes(i), 100);
                Assert.Equal("FSNL", s.Sample!.Phase);
            }
            Assert.False(s.NeedsSeed);
            Assert.True(((Fifo2State)s.State).Seeded);

            s = det.Step(s.State, t.AddMinutes(6), 100);
            Assert.Equal("SYNC", s.Sample!.Phase);
        }

        [Fact]
        public void Seed_Requires_Window_Values()
        {
            Assert.Throws<ArgumentException>(() => Std().Seed(new double[] { 1, 2, 3 }));
        }

        [Fact]
        public void Percentile_Matches_Numpy_Linear()
        {
            // np.percentile([1,2,3,4], 1) = 1.03 ; np.percentile([5], 1) = 5
            Assert.Equal(1.03, Fifo2Detector.Percentile(new double[] { 1, 2, 3, 4 }, 1), 12);
            Assert.Equal(5, Fifo2Detector.Percentile(new double[] { 5 }, 1));
            Assert.Equal(0, Fifo2Detector.Delta(new double[] { 7, 7, 7 }));
        }

        // ---------------------------------------------------------------- registry wiring

        [Fact]
        public void Factory_Builds_Detector_From_Registry_Row()
        {
            var db = Path.Combine(Path.GetTempPath(), "cb_det_" + Guid.NewGuid().ToString("N") + ".db");
            try
            {
                var cfg = Path.Combine(AppContext.BaseDirectory, "config");
                var store = new CbRegistryStore(db, cfg);
                var r = store.Import(File.ReadAllText(Path.Combine(cfg, "cb_config.json")), false);
                Assert.True(r.Ok, string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message)));

                var dets = CbDetectorFactory.CreateAll(store.Load());
                var f = Assert.IsType<Fifo2Detector>(dets["FIFO2_STD"]);
                Assert.Equal(new Fifo2Params(3, 29, 2, null, 180), f.P);
            }
            finally
            {
                Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
                try { File.Delete(db); } catch { /* temp */ }
            }
        }

        [Fact]
        public void Factory_Rejects_Unknown_Type_And_Bad_Params()
        {
            Assert.Throws<NotSupportedException>(() => CbDetectorFactory.Create("canary", "{}"));
            Assert.Throws<FormatException>(() => CbDetectorFactory.Create("fifo2", "{\"k\":3,\"window\":29}"));
            Assert.Throws<FormatException>(() => CbDetectorFactory.Create("fifo2", "{\"k\":0,\"window\":29,\"for_polls\":2}"));
        }
    }
}
