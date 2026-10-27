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
}
