#nullable enable
using System;
using System.IO;
using System.Text.Json;
using System.Threading;

namespace Uroboros
{
    /// <summary>
    /// Stage values:
    ///   1 = normal   (Aquadat online, Aquadat.refresh runs)
    ///   0 = offline  (Aquadat unreachable, LabVenture writes to Uroboros)
    ///   2 = syncing  (Aquadat back online, pushing pending records to Aquadat)
    /// </summary>
    public static class StageManager
    {
        private static volatile int _current = 1;
        private static readonly object _fileLock = new();
        private static string _stagePath = "stage.json";

        public static int Current => _current;

        public static void Init(string baseDir)
        {
            _stagePath = Path.Combine(baseDir, "stage.json");
            LoadFromDisk();
        }

        public static void SetStage(int stage)
        {
            Volatile.Write(ref _current, stage);
            SaveToDisk(stage);
        }

        private static void LoadFromDisk()
        {
            try
            {
                if (!File.Exists(_stagePath)) return;
                var json = File.ReadAllText(_stagePath);
                using var doc = JsonDocument.Parse(json);
                if (doc.RootElement.TryGetProperty("stage", out var v) && v.TryGetInt32(out var s))
                    Volatile.Write(ref _current, s);
            }
            catch { /* if corrupt, keep default 1 */ }
        }

        /// <summary>Debounced Aquadat reachability used by Aquadat.ping for stage changes (shared across task instances).</summary>
        public static readonly ReachabilityDebouncer Ping = new(ReachabilityDebouncer.DefaultRequired);

        private static void SaveToDisk(int stage)
        {
            try
            {
                var json = JsonSerializer.Serialize(new { stage, updated_at = DateTime.UtcNow.ToString("o") });
                lock (_fileLock)
                    File.WriteAllText(_stagePath, json);
            }
            catch { }
        }
    }

    /// <summary>
    /// Ping debounce: a reachability reading that differs from the committed one must repeat
    /// <see cref="Required"/> times in a row before it is committed, so a flapping Aquadat.ping
    /// (1,0,1,0…) does not switch the stage back and forth. Same rule as LabVenture stageMonitor (STABLE_POLLS = 2).
    /// The committed value starts from the current stage (0 = unreachable, 1/2 = reachable), so a reading that
    /// agrees with the stage loaded from stage.json acts at once and only a change needs confirming.
    /// </summary>
    public sealed class ReachabilityDebouncer
    {
        public const int DefaultRequired = 2;

        private readonly object _lock = new();
        private bool? _stable;
        private bool _candidate;
        private int _count;

        public ReachabilityDebouncer(int required) { Required = Math.Max(1, required); }

        public int Required { get; }

        /// <summary>Feed one ping result; returns the committed (debounced) reachability.</summary>
        public bool Observe(bool reachable, int currentStage)
        {
            lock (_lock)
            {
                _stable ??= currentStage != 0;
                if (reachable == _stable) { _count = 0; return _stable.Value; }
                if (_count > 0 && _candidate == reachable) _count++;
                else { _candidate = reachable; _count = 1; }
                if (_count >= Required) { _stable = reachable; _count = 0; }
                return _stable.Value;
            }
        }

        /// <summary>Consecutive readings that disagree with the committed value (0 = none pending).</summary>
        public int PendingCount { get { lock (_lock) return _count; } }

        public void Reset() { lock (_lock) { _stable = null; _count = 0; } }
    }
}
