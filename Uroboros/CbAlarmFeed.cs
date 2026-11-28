#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;

namespace Uroboros
{
    // =====================================================================================
    // Connector box → alarm feed (IoT room / annunciators / MHxView).
    // The alarm_feed sink turns an announcing verdict (rule.then.title / playlist) into an AlarmItem on
    // CbAlarmBoard; AlarmPublisher merges the board into the level-based "uroboros-alarm" payload, so the
    // devices, the IoT room popup and the audio library's "missing clip" check see cb alarms unchanged.
    // One alarm per param (the latest verdict replaces the previous one = a new alarm_id → sounds again);
    // it stays active for hold_sec, then drops out of the list (= cleared on the device side).
    // Text, playlist, severity, zone and hold time all come from cb_rule / cb_sink params.
    // =====================================================================================

    /// <summary>alarm_feed sink: announcing verdicts → <see cref="CbAlarmBoard"/>. Everything is also logged.</summary>
    public sealed class AlarmFeedSink : ICbSink
    {
        public const string SlotTypeCode = "alarm_feed";
        public const int DefaultHoldSec = 900;
        public const int DefaultRepeat = 2;

        public string SlotType => SlotTypeCode;
        public string Zone { get; }
        public int HoldSec { get; }
        public int Repeat { get; }
        private readonly Func<DateTimeOffset> _now;

        public AlarmFeedSink(string zone, int holdSec, int repeat, Func<DateTimeOffset>? now = null)
        {
            Zone = zone;
            HoldSec = Math.Max(1, holdSec);
            Repeat = Math.Max(1, repeat);
            _now = now ?? (() => DateTimeOffset.UtcNow);
        }

        public static ICbSink FromParams(JsonElement p) => new AlarmFeedSink(
            p.TryGetProperty("zone", out var z) && z.ValueKind == JsonValueKind.String ? z.GetString()! : "",
            p.TryGetProperty("hold_sec", out var h) && h.ValueKind == JsonValueKind.Number ? h.GetInt32() : DefaultHoldSec,
            p.TryGetProperty("repeat", out var r) && r.ValueKind == JsonValueKind.Number ? r.GetInt32() : DefaultRepeat);

        public void Emit(CbSinkMessage m, ILogger log)
        {
            log.Info("[CB:alarm_feed] " + m.Text);
            if (m.Kind != "verdict" || m.Verdict is not { Announces: true } v || m.EventId is not { } eventId) return;

            var now = _now();
            var hold = v.HoldSec is > 0 ? v.HoldSec.Value : HoldSec;
            var title = v.Title ?? m.Param;
            var item = new AlarmItem
            {
                AlarmId = "cb:" + m.Param + ":" + eventId.ToString(CultureInfo.InvariantCulture),
                Kind = "cb",
                Active = true,
                Severity = v.Severity ?? "warning",
                Zone = Zone,
                Title = title,
                Value = m.Pv is { } pv && double.IsFinite(pv) ? pv : 0, // NaN would break the JSON payload
                Unit = m.Unit ?? "",
                Horn = v.Severity ?? "warning",
                Playlist = v.Playlist?.ToList() ?? new List<string>(),
                FallbackText = title,
                Repeat = Repeat,
                TtlSec = hold,
                Since = CbAlarmBoard.Iso7(m.T),
            };
            if (m.Test) TestSignal.Apply(item);   // fake SCADA value (LabVenture test mode): "นี่เป็นสัญญาณทดสอบ …"
            CbAlarmBoard.Raise(m.Param, item, now.AddSeconds(hold));
            log.Info($"[CB:alarm_feed] raised {item.AlarmId} severity={item.Severity} hold={hold}s \"{title}\"");
        }
    }

    /// <summary>Active cb alarms in RAM (lost on restart, like the detector state). Thread-safe.</summary>
    public static class CbAlarmBoard
    {
        private static readonly object L = new();
        private static readonly Dictionary<string, (AlarmItem Item, DateTimeOffset Until)> Items = new(StringComparer.Ordinal);

        /// <summary>Bumped on every raise / expiry, so a caller can publish only when something changed.</summary>
        public static long Version { get; private set; }

        public static void Raise(string param, AlarmItem item, DateTimeOffset until)
        {
            lock (L)
            {
                Items[param] = (item, until);
                Version++;
            }
        }

        /// <summary>Alarms still inside their hold time (expired ones are dropped); ttl_sec = time left.</summary>
        public static IReadOnlyList<AlarmItem> Active(DateTimeOffset now)
        {
            lock (L)
            {
                var gone = Items.Where(kv => kv.Value.Until <= now).Select(kv => kv.Key).ToList();
                foreach (var k in gone) Items.Remove(k);
                if (gone.Count > 0) Version++;
                return Items.Values.OrderBy(x => x.Item.AlarmId, StringComparer.Ordinal).Select(x =>
                {
                    var a = Copy(x.Item);
                    a.TtlSec = Math.Max(1, (int)Math.Ceiling((x.Until - now).TotalSeconds));
                    return a;
                }).ToList();
            }
        }

        /// <summary>Drops the test-mode alarms (fake SCADA value cleared / expired).</summary>
        public static void RemoveTest()
        {
            lock (L)
            {
                var gone = Items.Where(kv => kv.Value.Item.Test == true).Select(kv => kv.Key).ToList();
                foreach (var k in gone) Items.Remove(k);
                if (gone.Count > 0) Version++;
            }
        }

        public static void Clear()
        {
            lock (L) { Items.Clear(); Version++; }
        }

        // InvariantCulture: the plant PC runs a Thai locale (Buddhist calendar)
        public static string Iso7(DateTimeOffset t)
            => t.ToOffset(TimeSpan.FromHours(7)).ToString("yyyy-MM-dd'T'HH:mm:sszzz", CultureInfo.InvariantCulture);

        private static AlarmItem Copy(AlarmItem a) => new()
        {
            AlarmId = a.AlarmId, Kind = a.Kind, Active = a.Active, Severity = a.Severity, Zone = a.Zone, Title = a.Title,
            Value = a.Value, Unit = a.Unit, Z = a.Z, Horn = a.Horn, Playlist = a.Playlist.ToList(), FallbackText = a.FallbackText,
            Repeat = a.Repeat, TtlSec = a.TtlSec, Since = a.Since, Ui = a.Ui, Test = a.Test,
        };
    }
}
