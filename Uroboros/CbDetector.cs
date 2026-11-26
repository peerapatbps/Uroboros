#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;

namespace Uroboros
{
    // =====================================================================================
    // Connector box — detector box (design 07 §0, §5.1, §8 step 2).
    // A detector only says "this signal changed": direction + the numbers behind it.
    // Judging SP vs PV, severity and messages belong to the checker / rules (registry).
    // Detectors are pure: Step(state, ts, value) → new state + sample (+ trigger on onset).
    // =====================================================================================

    /// <summary>What a detector emits on alarm onset. Ids (param/signal/equipment) are added by the box wiring.</summary>
    public sealed record DetectorTrigger(char Dir, DateTimeOffset T, double Before, double At, double Z, double Sigma);

    /// <summary>Per-poll view of the detector (feeds /api/cb/monitor and the replay parity test).</summary>
    public sealed record DetectorSample(
        DateTimeOffset T, double Value, string Phase, double Center, double Sigma, double EffSigma,
        double Z, bool Outlier, bool Alarm, bool Suppressed);

    public sealed record DetectorStep(
        object State,
        DetectorSample? Sample,          // null = point ignored (NaN, duplicate or older timestamp)
        DetectorTrigger? Trigger,        // non-null only on onset (alarm false → true)
        bool NeedsSeed);                 // true while the detector has no baseline (caller may Seed from history)

    public interface ITriggerDetector
    {
        string SlotType { get; }
        /// <summary>History points the runner gives <see cref="Seed"/> (oldest → newest).</summary>
        int SeedCount { get; }
        /// <summary>Largest gap between consecutive seed points that still counts as one continuous series.</summary>
        TimeSpan MaxGap { get; }
        /// <summary>Empty state: collects live values until it can seed itself (FSNL).</summary>
        object NewState();
        /// <summary>FSNL from history (oldest → newest), e.g. aq2_series. Needs at least the window size.</summary>
        object Seed(IReadOnlyList<double> valuesOldestFirst, DateTimeOffset? lastTs = null);
        DetectorStep Step(object state, DateTimeOffset ts, double value, bool suppress = false);
    }

    // ------------------------------------------------------------------ fifo2

    public sealed record Fifo2Params(double K, int Window, int ForPolls, double? SigmaFloor, double StaleSec)
    {
        /// <summary>Gap that sends the detector back to FSNL (replay harness default --stale-sec).</summary>
        public const double DefaultStaleSec = 180;

        /// <summary>σ_floor = FloorDeltaFactor · δ / k, δ = 1st percentile of non-zero |diff| of the seed (aq2_replay.py).</summary>
        public const double FloorDeltaFactor = 1.001;

        public static Fifo2Params FromJson(string paramsJson)
        {
            using var d = JsonDocument.Parse(paramsJson);
            var r = d.RootElement;
            double Num(string n) => r.TryGetProperty(n, out var v) ? v.GetDouble()
                : throw new FormatException($"fifo2 params: '{n}' is required");
            double? Opt(string n) => r.TryGetProperty(n, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;

            var p = new Fifo2Params(
                K: Num("k"),
                Window: checked((int)Num("window")),
                ForPolls: checked((int)Num("for_polls")),
                SigmaFloor: Opt("sigma_floor"),
                StaleSec: Opt("stale_sec") ?? DefaultStaleSec);
            p.Validate();
            return p;
        }

        public void Validate()
        {
            if (!(K > 0)) throw new FormatException("fifo2 params: k must be > 0");
            if (Window < 2) throw new FormatException("fifo2 params: window must be >= 2");
            if (ForPolls < 1) throw new FormatException("fifo2 params: for_polls must be >= 1");
            if (SigmaFloor is < 0) throw new FormatException("fifo2 params: sigma_floor must be >= 0");
            if (!(StaleSec > 0)) throw new FormatException("fifo2 params: stale_sec must be > 0");
        }
    }

    /// <summary>Immutable fifo2 state. Arrays are never mutated after construction.</summary>
    public sealed record Fifo2State(
        bool Seeded,
        double[] H,              // baseline window, oldest → newest (Seeded only)
        double[] Collect,        // live values gathered while not seeded
        int Consec,
        bool Active,
        double SigmaFloor,
        DateTimeOffset? LastTs);

    /// <summary>
    /// fifo2 = full FIFO z-score: center/σ (population) of the previous <c>window</c> values,
    /// σ̂ = max(σ, σ_floor), outlier = |z| ≥ k, alarm after <c>for_polls</c> consecutive outliers and
    /// held while outliers continue. Every value enters the window (push 1 / drop 1).
    /// Port of <c>step()</c> in handoff/Aquadat2/tagdump/aq2_replay.py (variant fifo1/fifo2),
    /// incl. the driver's FSNL seed, stale re-seed and duplicate/NaN handling.
    /// </summary>
    public sealed class Fifo2Detector : ITriggerDetector
    {
        public const string SlotTypeCode = "fifo2";
        public string SlotType => SlotTypeCode;
        public Fifo2Params P { get; }
        /// <summary>window + 1 = n_seed of the replay driver (δ uses window+1 values).</summary>
        public int SeedCount => P.Window + 1;
        public TimeSpan MaxGap => TimeSpan.FromSeconds(P.StaleSec);

        public Fifo2Detector(Fifo2Params p)
        {
            p.Validate();
            P = p;
        }

        public object NewState()
            => new Fifo2State(false, Array.Empty<double>(), Array.Empty<double>(), 0, false, P.SigmaFloor ?? 0, null);

        public object Seed(IReadOnlyList<double> valuesOldestFirst, DateTimeOffset? lastTs = null)
        {
            var vals = valuesOldestFirst.Where(v => !double.IsNaN(v) && !double.IsInfinity(v)).ToArray();
            if (vals.Length < P.Window)
                throw new ArgumentException($"fifo2 seed needs >= {P.Window} values, got {vals.Length}");

            // δ from the last window+1 values (= n_seed in the replay driver)
            var forDelta = vals.Skip(Math.Max(0, vals.Length - (P.Window + 1))).ToArray();
            var floor = P.SigmaFloor ?? Fifo2Params.FloorDeltaFactor * Delta(forDelta) / P.K;
            var h = vals.Skip(vals.Length - P.Window).ToArray();
            return new Fifo2State(true, h, Array.Empty<double>(), 0, false, floor, lastTs);
        }

        public DetectorStep Step(object state, DateTimeOffset ts, double value, bool suppress = false)
        {
            var st = (Fifo2State)state;

            if (double.IsNaN(value) || double.IsInfinity(value))
                return new DetectorStep(st, null, null, !st.Seeded);
            if (st.LastTs is { } last && ts <= last)   // AQ2 last_ts did not move → window does not move
                return new DetectorStep(st, null, null, !st.Seeded);

            // readiness: a gap longer than stale_sec drops the baseline (FSNL again)
            if (st.Seeded && st.LastTs is { } prev && (ts - prev).TotalSeconds > P.StaleSec)
                st = st with { Seeded = false, H = Array.Empty<double>(), Collect = Array.Empty<double>(), Consec = 0, Active = false };

            if (!st.Seeded)
            {
                var collect = st.Collect.Append(value).ToArray();
                if (collect.Length >= P.Window + 1)
                {
                    // same as the driver's re-seed: last n_seed values incl. the current one; this poll is FSNL
                    var seeded = (Fifo2State)Seed(collect, ts);
                    return new DetectorStep(seeded, Fsnl(ts, value), null, false);
                }
                return new DetectorStep(st with { Collect = collect, LastTs = ts }, Fsnl(ts, value), null, true);
            }

            var a = AnomalyMath.Evaluate(st.H, value, st.SigmaFloor);
            var outlier = Math.Abs(a.Z) >= P.K;

            var h = new double[st.H.Length];
            Array.Copy(st.H, 1, h, 0, st.H.Length - 1);
            h[^1] = value;

            int consec;
            bool active;
            if (suppress)
            {
                consec = 0;
                active = false;
            }
            else
            {
                consec = outlier ? st.Consec + 1 : 0;
                active = outlier && (st.Active || consec >= P.ForPolls);
            }

            var next = st with { H = h, Consec = consec, Active = active, LastTs = ts };
            var sample = new DetectorSample(ts, value, "SYNC", a.Mean, a.Sigma, a.EffSigma, a.Z, outlier, active, suppress);
            var trig = active && !st.Active
                ? new DetectorTrigger(a.Z >= 0 ? '+' : '-', ts, a.Mean, value, a.Z, a.EffSigma)
                : null;
            return new DetectorStep(next, sample, trig, false);
        }

        private static DetectorSample Fsnl(DateTimeOffset ts, double value)
            => new(ts, value, "FSNL", double.NaN, double.NaN, double.NaN, double.NaN, false, false, false);

        /// <summary>δ = 1st percentile (numpy linear interpolation) of non-zero finite |diff|; 0 if none.</summary>
        public static double Delta(IReadOnlyList<double> values)
        {
            var d = new List<double>();
            for (var i = 1; i < values.Count; i++)
            {
                var x = Math.Abs(values[i] - values[i - 1]);
                if (double.IsFinite(x) && x > 0) d.Add(x);
            }
            if (d.Count == 0) return 0;
            d.Sort();
            return Percentile(d, 1);
        }

        /// <summary>numpy.percentile default ("linear"): rank = (n−1)·q/100.</summary>
        public static double Percentile(IReadOnlyList<double> sorted, double q)
        {
            var n = sorted.Count;
            if (n == 1) return sorted[0];
            var rank = (n - 1) * q / 100.0;
            var lo = (int)Math.Floor(rank);
            var hi = Math.Min(lo + 1, n - 1);
            var frac = rank - lo;
            return sorted[lo] + (sorted[hi] - sorted[lo]) * frac;
        }
    }

    // ------------------------------------------------------------------ factory (slot type code → class)

    /// <summary>
    /// cb_detector row → detector instance. Adding a detector type = one class + one Register line + one
    /// cb_slot_type row with its schema file.
    /// </summary>
    public static class CbDetectorFactory
    {
        private static readonly Dictionary<string, Func<string, ITriggerDetector>> Map = new(StringComparer.Ordinal)
        {
            [Fifo2Detector.SlotTypeCode] = json => new Fifo2Detector(Fifo2Params.FromJson(json)),
        };

        public static IReadOnlyCollection<string> SupportedSlotTypes => Map.Keys;

        public static ITriggerDetector Create(string slotTypeCode, string paramsJson)
            => Map.TryGetValue(slotTypeCode, out var f)
                ? f(paramsJson)
                : throw new NotSupportedException(string.Format(CultureInfo.InvariantCulture,
                    "detector slot type '{0}' has no implementation (supported: {1})",
                    slotTypeCode, string.Join(", ", Map.Keys)));

        /// <summary>Build every detector in a registry snapshot, keyed by cb_detector.code.</summary>
        public static Dictionary<string, ITriggerDetector> CreateAll(CbRegistrySnapshot s)
        {
            var slot = s.SlotTypes.ToDictionary(x => x.Id, x => x.Code);
            return s.Detectors.ToDictionary(d => d.Code, d => Create(slot[d.SlotTypeId], d.ParamsJson), StringComparer.Ordinal);
        }
    }
}
