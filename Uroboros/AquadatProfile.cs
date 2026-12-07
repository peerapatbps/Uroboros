#nullable enable
using System;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    public enum AquadatVersion { V1 = 1, V2 = 2 }

    /// <summary>
    /// Single source of truth for "which Aquadat are we talking to". One switch selects the whole
    /// path: the data API, the credentials file, and the brute-force rule. Every aquadat caller
    /// (AquadatFast.ProcessMultiAsync, the login probes) asks this instead of its own env flag.
    ///
    /// Resolution order for <see cref="Current"/>:
    ///   1. runtime override — set at runtime through the admin API (POST /admin/aquadat/version),
    ///      persisted in engine_admin.db so it survives a restart. This is what BellBeast's admin
    ///      screen flips, instead of editing start.ps1.
    ///   2. env AQUADAT_VERSION = 1 | 2   (the default baked into start.ps1)
    ///   3. back-compat: legacy AQ2_READ=1 still means "use aquadat2" (V2)
    ///   4. default = V1
    ///
    /// Fork summary:
    ///   V1 (aquadat1): GET :12007/api/aquaDATService/Data · media/init.ini · brute = 8 identical digits
    ///   V2 (aquadat2): REST/CTS on aquadat2.mwa.co.th · media/aquadat2.ini · brute = 12 identical digits
    /// (the V2 brute-force rotation runs on the ADFS login path — see Aquadat2LoginProbe; REST is one-shot.)
    /// </summary>
    public static class AquadatProfile
    {
        // 0 = no runtime override; 1|2 = forced version chosen via the admin API.
        private static int _runtimeOverride;
        private static Func<int, string?, CancellationToken, Task>? _persist;

        /// <summary>The effective version right now (runtime override → env → default V1).</summary>
        public static AquadatVersion Current
        {
            get
            {
                int o = Volatile.Read(ref _runtimeOverride);
                if (o == 1 || o == 2) return (AquadatVersion)o;
                return ResolveFromEnv();
            }
        }

        public static bool UsesV2 => Current == AquadatVersion.V2;

        /// <summary>Where the current value comes from: "runtime" (admin), "env", or "default".</summary>
        public static string Source
        {
            get
            {
                int o = Volatile.Read(ref _runtimeOverride);
                if (o == 1 || o == 2) return "runtime";
                var v = (Environment.GetEnvironmentVariable("AQUADAT_VERSION") ?? "").Trim();
                if (v is "1" or "2") return "env";
                if (string.Equals(Environment.GetEnvironmentVariable("AQ2_READ"), "1", StringComparison.Ordinal)) return "env";
                return "default";
            }
        }

        private static AquadatVersion ResolveFromEnv()
        {
            var v = (Environment.GetEnvironmentVariable("AQUADAT_VERSION") ?? "").Trim();
            if (v == "2") return AquadatVersion.V2;
            if (v == "1") return AquadatVersion.V1;
            if (string.Equals(Environment.GetEnvironmentVariable("AQ2_READ"), "1", StringComparison.Ordinal))
                return AquadatVersion.V2;
            return AquadatVersion.V1;
        }

        // ---- brute-force fork -------------------------------------------------------------------
        // The MWA repeated-digit password: one identical digit repeated. The length differs per
        // version; this is the one place that difference lives.
        //   V1 = 8   (aquadat1 Enroll — AquadatFast.LoginToAPI)
        //   V2 = 12  (aquadat2 ADFS   — Aquadat2LoginProbe.BuildCandidates), override AQ2_PATTERN_LEN
        public static int BrutePatternLen(AquadatVersion v)
        {
            if (v == AquadatVersion.V2)
            {
                var s = Environment.GetEnvironmentVariable("AQ2_PATTERN_LEN");
                if (!string.IsNullOrWhiteSpace(s) && int.TryParse(s, out var n) && n > 0) return n;
                return 12;
            }
            return 8;
        }

        // ---- runtime override wiring (admin API) ------------------------------------------------

        /// <summary>
        /// Install the persisted runtime override (if any) loaded at startup, and the callback that
        /// saves a new value. Call once during boot, before tasks start.
        /// </summary>
        public static void InitRuntime(int? persistedVersion, Func<int, string?, CancellationToken, Task> persist)
        {
            _persist = persist;
            if (persistedVersion is 1 or 2) Volatile.Write(ref _runtimeOverride, persistedVersion.Value);
        }

        /// <summary>The forced version set via the admin API, or null when falling back to env/default.</summary>
        public static int? RuntimeOverrideOrNull
        {
            get { int o = Volatile.Read(ref _runtimeOverride); return (o == 1 || o == 2) ? o : null; }
        }

        /// <summary>
        /// Switch version at runtime (admin API). Persists the choice and drops the cached aquadat2
        /// session so the next task tick logs in through the newly selected path. Takes effect on the
        /// next task run (tasks read <see cref="Current"/> at the start of each run).
        /// </summary>
        public static async Task SetVersionAsync(AquadatVersion v, string? by, CancellationToken ct = default)
        {
            Volatile.Write(ref _runtimeOverride, (int)v);
            var p = _persist;
            if (p is not null) await p((int)v, by, ct).ConfigureAwait(false);
            // cached token belongs to the old path — force a fresh login next time.
            Aquadat2Session.InvalidateShared();
        }

        /// <summary>Clear the runtime override and fall back to env/default. Persists the cleared state.</summary>
        public static async Task ClearRuntimeOverrideAsync(string? by, CancellationToken ct = default)
        {
            Volatile.Write(ref _runtimeOverride, 0);
            var p = _persist;
            if (p is not null) await p(0, by, ct).ConfigureAwait(false);
            Aquadat2Session.InvalidateShared();
        }
    }
}
