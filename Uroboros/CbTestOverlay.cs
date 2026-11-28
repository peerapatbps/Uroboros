#nullable enable
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;

namespace Uroboros
{
    // ======================================================================
    // Test mode for the connector box (LabVenture /config test panel, SCADA tab).
    // A fake value for one cb signal is held IN MEMORY only and expires on its own. While present, cb.runner
    // feeds it to the detector instead of the AQ2 value (fresh time every tick), so the whole chain runs for
    // real: fifo2 → checker → rules → alarm_feed → IoT room → device. It is NOT written to ev_signal_window and
    // not shown on the monitor graph. Alarms raised from it carry "test": true (TestSignal), their events are
    // acked by "testmode". When the value is cleared / expires, the detector of that signal is reseeded from
    // the real window, so the real value coming back does not count as a change. Restart clears everything.
    // ======================================================================

    public sealed class CbTestSignalEntry
    {
        public string Signal { get; init; } = "";
        public double Value { get; init; }
        public DateTimeOffset InjectedAt { get; init; }
        public DateTimeOffset ExpiresAt { get; init; }
        public string? Note { get; init; }
    }

    public static class CbTestOverlay
    {
        public const int MaxTtlMin = 240;
        public const string AckBy = "testmode";

        private static readonly ConcurrentDictionary<string, CbTestSignalEntry> Entries = new(StringComparer.Ordinal);
        private static readonly ConcurrentDictionary<string, byte> Released = new(StringComparer.Ordinal);
        private static readonly ConcurrentDictionary<long, DateTimeOffset> TestEvents = new();

        public static bool Any => !Entries.IsEmpty;

        public static CbTestSignalEntry Set(string signal, double value, int ttlMin, string? note, DateTimeOffset now)
        {
            var e = new CbTestSignalEntry
            {
                Signal = signal, Value = value, InjectedAt = now,
                ExpiresAt = now.AddMinutes(Math.Clamp(ttlMin, 1, MaxTtlMin)), Note = note,
            };
            Entries[signal] = e;
            Released.TryRemove(signal, out _);
            return e;
        }

        /// <summary>One signal, or all when null. The test alarms leave the board too. Returns removed count.</summary>
        public static int Clear(string? signal)
        {
            var keys = signal is null ? Entries.Keys.ToList() : new List<string> { signal };
            var n = 0;
            foreach (var k in keys)
                if (Entries.TryRemove(k, out _)) { Released[k] = 0; n++; }
            CbAlarmBoard.RemoveTest();
            return n;
        }

        /// <summary>Active fake value of a signal (an expired one is released here).</summary>
        public static CbTestSignalEntry? Get(string signal, DateTimeOffset now)
        {
            if (Entries.IsEmpty || !Entries.TryGetValue(signal, out var e)) return null;
            if (now < e.ExpiresAt) return e;
            if (Entries.TryRemove(signal, out _)) { Released[signal] = 0; CbAlarmBoard.RemoveTest(); }
            return null;
        }

        public static IReadOnlyList<CbTestSignalEntry> Snapshot(DateTimeOffset now)
            => Entries.Keys.ToList().Select(k => Get(k, now)).Where(e => e != null).Select(e => e!)
                      .OrderBy(e => e.Signal, StringComparer.Ordinal).ToList();

        /// <summary>Signals whose fake value ended since the last call (the runner reseeds their detectors).</summary>
        public static IReadOnlyList<string> TakeReleased()
        {
            var l = Released.Keys.ToList();
            foreach (var k in l) Released.TryRemove(k, out _);
            return l;
        }

        public static void MarkEvent(long eventId, DateTimeOffset now)
        {
            TestEvents[eventId] = now;
            foreach (var kv in TestEvents.Where(kv => now - kv.Value > TimeSpan.FromDays(1)).ToList()) TestEvents.TryRemove(kv.Key, out _);
        }

        public static bool IsTestEvent(long? eventId) => eventId is { } id && TestEvents.ContainsKey(id);

        /// <summary>For tests.</summary>
        public static void Reset()
        {
            Entries.Clear();
            Released.Clear();
            TestEvents.Clear();
        }
    }
}
