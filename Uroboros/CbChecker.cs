#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    // =====================================================================================
    // Connector box — checker box (design 07 §0, §5.1, §6, §7, §8 step 5).
    //   Ingest   : detector trigger → ev_trigger → new ev_event (check_due = t + settle_sec)
    //              or merged into a pending event of the same param within merge_sec / swap_window_sec
    //   CheckDue : for each due event → read SP / PV / group members → facts → first matching cb_rule
    //              → verdict on ev_event (or retry). The rule's case action is recorded for the case box.
    // Statuses, severities, causes and case actions come only from cb_rule.then_json / cb_param.severity_json.
    // =====================================================================================

    // ------------------------------------------------------------------ tolerance slots

    public interface ITolerance
    {
        string SlotType { get; }
        /// <summary>Tolerance in signal units. sigmaHat = detector σ̂ of the trigger(s) (combined for groups).</summary>
        double? Of(double? sigmaHat, double? sp);
    }

    public sealed class SigmaTolerance : ITolerance
    {
        public string SlotType => "sigma";
        public double K { get; }
        public double SigmaFloor { get; }
        public SigmaTolerance(double k, double sigmaFloor) { K = k; SigmaFloor = sigmaFloor; }
        public double? Of(double? sigmaHat, double? sp) => sigmaHat is { } s ? K * Math.Max(s, SigmaFloor) : null;
    }

    public sealed class AbsTolerance : ITolerance
    {
        public string SlotType => "abs";
        public double Tol { get; }
        public AbsTolerance(double tol) => Tol = tol;
        public double? Of(double? sigmaHat, double? sp) => Tol;
    }

    public static class CbToleranceFactory
    {
        private static readonly Dictionary<string, Func<JsonElement, ITolerance>> Map = new(StringComparer.Ordinal)
        {
            ["sigma"] = p => new SigmaTolerance(p.GetProperty("k").GetDouble(),
                p.TryGetProperty("sigma_floor", out var f) ? f.GetDouble() : 0),
            ["abs"] = p => new AbsTolerance(p.GetProperty("tol").GetDouble()),
        };

        public static ITolerance Create(string slotTypeCode, string paramsJson)
        {
            if (!Map.TryGetValue(slotTypeCode, out var f))
                throw new NotSupportedException($"tolerance slot type '{slotTypeCode}' has no implementation (supported: {string.Join(", ", Map.Keys)})");
            using var d = JsonDocument.Parse(paramsJson);
            return f(d.RootElement);
        }
    }

    // ------------------------------------------------------------------ facts

    /// <summary>A group member as seen by the checker. Before = trigger.before if it triggered, else = After.</summary>
    public sealed record MemberView(string Position, long EquipmentId, double? Before, double? After, char? TriggerDir, double? SigmaHat);

    public sealed record FactsInput(
        char Dir,
        int Tries,
        int MaxTries,
        bool HasSpSignal,
        double? SpBefore,
        double? SpNow,
        double? PvNow,
        double? Tol,
        char? CaseDir,                       // dir of the open case's opening event (null = no open case)
        IReadOnlyList<MemberView>? Members,  // null = equipment scope
        string? Aggregate,
        double? ActiveOn,
        double? GroupTol,
        double? CaseTotalBefore = null);     // group total before the open case's opening event

    /// <summary>Facts in the rule vocabulary (cb_config.schema.json rule.when). null = not applicable / unknown.</summary>
    public sealed record CbFacts(
        bool? SpAvailable, bool? CanRetry, bool? SpChanged, char? SpDir, bool? SpDirMatches, bool? PvOnSp,
        bool CaseOpen, string? DirVsCase, int Tries,
        string? ActiveBefore, string? ActiveAfter, bool? PeerOpposite, bool? GroupTotalOk,
        double? GroupTotalBefore, double? GroupTotalAfter, bool? GroupTotalRestored = null,
        bool? WasActive = null, bool? IsActive = null)
    {
        /// <summary>Values the rule engine matches on (and templates can use).</summary>
        public Dictionary<string, object?> ToMatchMap() => new(StringComparer.Ordinal)
        {
            ["sp_available"] = SpAvailable,
            ["can_retry"] = CanRetry,
            ["sp_changed"] = SpChanged,
            ["sp_dir"] = SpDir?.ToString(),
            ["sp_dir_matches"] = SpDirMatches,
            ["pv_on_sp"] = PvOnSp,
            ["case_open"] = CaseOpen,
            ["dir_vs_case"] = DirVsCase,
            ["tries"] = Tries,
            ["active_before"] = ActiveBefore,
            ["active_after"] = ActiveAfter,
            ["peer_opposite"] = PeerOpposite,
            ["group_total_ok"] = GroupTotalOk,
            ["group_total_restored"] = GroupTotalRestored,
            ["was_active"] = WasActive,
            ["is_active"] = IsActive,
        };
    }

    public static class CbFactsBuilder
    {
        /// <summary>Relative epsilon for "SP changed" (setpoints are exact numbers; this only absorbs float noise).</summary>
        private const double SpEps = 1e-9;

        public static CbFacts Build(FactsInput i)
        {
            bool? spAvailable = i.HasSpSignal ? i.SpNow is not null : null;
            bool? canRetry = i.HasSpSignal ? i.Tries < i.MaxTries : null;

            bool? spChanged = null; char? spDir = null; bool? spDirMatches = null;
            if (i.SpBefore is { } b && i.SpNow is { } n)
            {
                var d = n - b;
                spChanged = Math.Abs(d) > SpEps * Math.Max(1, Math.Max(Math.Abs(b), Math.Abs(n)));
                if (spChanged == true)
                {
                    spDir = d > 0 ? '+' : '-';
                    spDirMatches = spDir == i.Dir;
                }
                else spDirMatches = false;
            }

            bool? pvOnSp = i.PvNow is { } pv && i.SpNow is { } sp && i.Tol is { } tol ? Math.Abs(pv - sp) <= tol : null;

            var caseOpen = i.CaseDir is not null;
            string? dirVsCase = i.CaseDir is { } cd ? (cd == i.Dir ? "same" : "opposite") : null;

            string? activeBefore = null, activeAfter = null;
            bool? peerOpposite = null, groupTotalOk = null, groupTotalRestored = null;
            double? totalBefore = null, totalAfter = null;
            if (i.Members is { } ms)
            {
                var dirs = ms.Where(m => m.TriggerDir is not null).Select(m => m.TriggerDir!.Value).Distinct().ToList();
                peerOpposite = dirs.Contains('+') && dirs.Contains('-');

                if (i.ActiveOn is { } on)
                {
                    activeBefore = Active(ms, m => m.Before, on);
                    activeAfter = Active(ms, m => m.After, on);
                }

                totalBefore = Total(ms, m => m.Before, i.Aggregate, i.ActiveOn);
                totalAfter = Total(ms, m => m.After, i.Aggregate, i.ActiveOn);
                if (totalBefore is { } tb && totalAfter is { } ta && i.GroupTol is { } gt)
                    groupTotalOk = Math.Abs(ta - tb) <= gt;
                // back to the level the group had before the open case started (group-level C1)
                if (i.CaseTotalBefore is { } cb && totalAfter is { } ta2 && i.GroupTol is { } gt2)
                    groupTotalRestored = Math.Abs(ta2 - cb) <= gt2;
            }

            return new CbFacts(spAvailable, canRetry, spChanged, spDir, spDirMatches, pvOnSp, caseOpen, dirVsCase, i.Tries,
                activeBefore, activeAfter, peerOpposite, groupTotalOk, totalBefore, totalAfter, groupTotalRestored);
        }

        /// <summary>
        /// Equipment-scope on/off state: was_active / is_active from the trigger's value before vs the PV now,
        /// against the active_on of the group the equipment belongs to (value ≥ active_on = active). Null when unknown.
        /// </summary>
        public static CbFacts WithSelfActive(CbFacts f, double? before, double? now, double? activeOn)
            => activeOn is { } on
                ? f with { WasActive = before is { } b ? b >= on : null, IsActive = now is { } n ? n >= on : null }
                : f;

        private static string? Active(IReadOnlyList<MemberView> ms, Func<MemberView, double?> v, double on)
            => ms.Any(m => v(m) is null) ? null
             : string.Concat(ms.Where(m => v(m) >= on).Select(m => m.Position).OrderBy(p => p, StringComparer.Ordinal));

        /// <summary>sum / mean / count_active of member values; null if any member value is missing.</summary>
        public static double? Total(IReadOnlyList<MemberView> ms, Func<MemberView, double?> v, string? aggregate, double? activeOn)
        {
            if (ms.Count == 0 || ms.Any(m => v(m) is null)) return null;
            var vals = ms.Select(m => v(m)!.Value).ToList();
            return aggregate switch
            {
                "sum" => vals.Sum(),
                "mean" => vals.Average(),
                "count_active" => activeOn is { } on ? vals.Count(x => x >= on) : null,
                _ => null,
            };
        }
    }

    // ------------------------------------------------------------------ rule engine

    public sealed record CbRule(long Id, int Ord, string Code, JsonObject When, JsonObject Then);

    public sealed record CbVerdict(long? RuleId, string? RuleCode, bool Retry, string? Status, string? Check, string? Cause,
                                   string? Severity, string CaseAction, IReadOnlyList<string> Unresolved,
                                   string? Title = null, IReadOnlyList<string>? Playlist = null, int? HoldSec = null)
    {
        /// <summary>A verdict a person should hear/see (then.title or then.playlist set) — what alarm sinks forward.</summary>
        public bool Announces => !string.IsNullOrWhiteSpace(Title) || Playlist is { Count: > 0 };
    }

    public static class CbRuleEngine
    {
        /// <summary>Outcome when no rule matches (design 07 §7 last row). The facts are kept so a rule can be added.</summary>
        public const string UnmatchedStatus = "unmatched";

        private static readonly Regex Placeholder = new(@"\{([A-Za-z_][A-Za-z0-9_]*)\}", RegexOptions.CultureInvariant);

        public static List<CbRule> Load(CbRegistrySnapshot s, long rulesetId)
            => s.Rules.Where(r => r.RulesetId == rulesetId && r.Enabled).OrderBy(r => r.Ord)
                .Select(r => new CbRule(r.Id, r.Ord, r.Code, JsonNode.Parse(r.WhenJson)!.AsObject(), JsonNode.Parse(r.ThenJson)!.AsObject()))
                .ToList();

        /// <summary>First rule (by ord) whose every `when` entry equals the fact. A null/missing fact never matches.</summary>
        public static CbRule? Match(IEnumerable<CbRule> rules, IReadOnlyDictionary<string, object?> facts)
            => rules.FirstOrDefault(r => r.When.All(kv => facts.TryGetValue(kv.Key, out var f) && Same(f, kv.Value)));

        /// <summary>The same comparison the engine uses for one `when` entry (also used by /api/cb/rules/test).</summary>
        public static bool FactMatches(object? fact, JsonNode? want) => Same(fact, want);

        public static CbVerdict Evaluate(IEnumerable<CbRule> rules, IReadOnlyDictionary<string, object?> facts,
                                         IReadOnlyDictionary<string, string?> context)
            => Evaluate(rules, null, facts, context);

        /// <summary>
        /// Rules first (if any); when the param has no ruleset or no rule matched, the param's default_then
        /// (cb_param.default_then_json) is the verdict: the detector result as is. Neither → unmatched.
        /// </summary>
        public static CbVerdict Evaluate(IEnumerable<CbRule> rules, JsonObject? defaultThen,
                                         IReadOnlyDictionary<string, object?> facts, IReadOnlyDictionary<string, string?> context)
        {
            var rule = Match(rules, facts);
            if (rule is not null) return Render(rule.Id, rule.Code, rule.Then, facts, context);
            if (defaultThen is not null) return Render(null, null, defaultThen, facts, context) with { Retry = false };
            return new CbVerdict(null, null, false, UnmatchedStatus, null, null, null, "none", Array.Empty<string>());
        }

        private static CbVerdict Render(long? ruleId, string? ruleCode, JsonObject then,
                                        IReadOnlyDictionary<string, object?> facts, IReadOnlyDictionary<string, string?> context)
        {
            var unresolved = new List<string>();
            string? T(string key)
                => then[key] is JsonValue v && v.TryGetValue<string>(out var s) ? Fill(s) : null;

            string Fill(string s)
            {
                return Placeholder.Replace(s, m =>
                {
                    var name = m.Groups[1].Value;
                    if (context.TryGetValue(name, out var cv) && cv != null) return cv;
                    if (facts.TryGetValue(name, out var fv) && fv != null) return Text(fv);
                    unresolved.Add(name);
                    return m.Value;
                });
            }

            var retry = then["retry"] is JsonValue rv && rv.TryGetValue<bool>(out var rb) && rb;
            // playlist = clip ids (with {placeholders}); ids are [a-z0-9_] on the audio side, so lower-case here
            var playlist = then["playlist"] is JsonArray pa
                ? pa.OfType<JsonValue>().Select(x => x.TryGetValue<string>(out var ps) ? Fill(ps).Trim().ToLowerInvariant() : "")
                    .Where(x => x.Length > 0).ToList()
                : null;
            int? holdSec = then["hold_sec"] is JsonValue hv && hv.TryGetValue<double>(out var hd) ? (int)hd : null;
            return new CbVerdict(ruleId, ruleCode, retry, T("status"), T("check"), T("cause"), T("severity"),
                T("case") ?? "none", unresolved.Distinct().ToList(), T("title"), playlist, holdSec);
        }

        private static bool Same(object? fact, JsonNode? want)
        {
            if (fact is null || want is not JsonValue w) return false;
            return fact switch
            {
                bool b => w.TryGetValue<bool>(out var wb) && wb == b,
                string s => w.TryGetValue<string>(out var ws) && ws == s,
                int i => w.TryGetValue<double>(out var wd) && wd == i,
                double d => w.TryGetValue<double>(out var wd2) && wd2 == d,
                _ => false,
            };
        }

        public static string Text(object v) => v switch
        {
            bool b => b ? "true" : "false",
            double d => d.ToString("R", CultureInfo.InvariantCulture),
            int i => i.ToString(CultureInfo.InvariantCulture),
            _ => Convert.ToString(v, CultureInfo.InvariantCulture) ?? "",
        };
    }

    // ------------------------------------------------------------------ checker

    public sealed record CheckOutcome(long EventId, string Kind /* verdict | retry */, CbVerdict? Verdict, CbFacts? Facts, string? Note,
                                      CaseOutcome? Case = null);

    /// <summary>
    /// Checker box. Built from one registry snapshot (rebuild on registry change). Not thread-safe per instance;
    /// the box runner calls Ingest/CheckDue from one loop.
    /// </summary>
    public sealed class CbChecker
    {
        public const string By = "checker";

        private static readonly JsonSerializerOptions FactsJson = new()
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        private readonly CbRegistrySnapshot _s;
        private readonly CbInputBox _input;
        private readonly CbRuntimeStore _rt;
        private readonly Func<DateTimeOffset> _now;
        private readonly Dictionary<long, ITolerance> _tolerances = new();
        private readonly CbCaseBox? _cases;

        /// <param name="cases">Case box applied in the same transaction as each verdict, so the next event's
        /// case facts already see it. Null = verdicts only (case actions stay pending for CbCaseBox.ApplyPending).</param>
        public CbChecker(CbRegistrySnapshot snapshot, CbInputBox input, CbRuntimeStore runtime, Func<DateTimeOffset>? now = null,
                         CbCaseBox? cases = null)
        {
            _s = snapshot;
            _cases = cases;
            _input = input;
            _rt = runtime;
            _now = now ?? (() => DateTimeOffset.UtcNow);
            var slot = _s.SlotTypes.ToDictionary(x => x.Id);
            foreach (var src in _s.Sources)
                if (slot[src.SlotTypeId].Kind == "tolerance")
                    _tolerances[src.Id] = CbToleranceFactory.Create(slot[src.SlotTypeId].Code, src.ParamsJson);
        }

        private CbParamRow ParamById(long id) => _s.Params.Single(p => p.Id == id);
        private CbGroupRow? GroupOf(CbParamRow p) => p.GroupId is { } g ? _s.Groups.Single(x => x.Id == g) : null;

        /// <summary>
        /// Value of a signal as the checker sees it: a test-mode fake (CbTestOverlay, LabVenture SCADA tab) wins over
        /// the source, so a test judges the injected value; otherwise the input box.
        /// </summary>
        private async Task<ValuePoint?> ReadAsync(string signal, DateTimeOffset t, CancellationToken ct)
            => CbTestOverlay.Get(signal, _now()) is { } fake
                ? new ValuePoint(t, fake.Value)
                : await _input.ReadAsync(signal, t, ct).ConfigureAwait(false);

        private static JsonObject Obj(string? json) => json is null ? new JsonObject() : JsonNode.Parse(json)!.AsObject();

        private static int Int(JsonObject o, string name, int fallback)
            => o[name] is JsonValue v && v.TryGetValue<double>(out var d) ? (int)d : fallback;

        // -------------------------------------------------------------- ingest

        /// <summary>
        /// Record a detector trigger for a param and attach it to a pending event of the same param that started
        /// within the merge window (max(merge_sec, group swap_window_sec)), else open a new event.
        /// Returns (triggerId, eventId, merged).
        /// </summary>
        public async Task<(long TriggerId, long EventId, bool Merged)> IngestAsync(string paramCode, string signalCode,
            DetectorTrigger t, CancellationToken ct)
        {
            var p = _s.Params.SingleOrDefault(x => x.Code == paramCode) ?? throw new ArgumentException($"unknown param '{paramCode}'");
            if (!p.Enabled) throw new InvalidOperationException($"param '{paramCode}' is disabled");
            var sig = _s.Signals.SingleOrDefault(x => x.Code == signalCode) ?? throw new ArgumentException($"unknown signal '{signalCode}'");
            var g = GroupOf(p);
            var window = Math.Max(p.MergeSec, g?.SwapWindowSec ?? 0);
            var settle = Int(Obj(p.SettleJson), "settle_sec", 0);

            // SP at trigger time (before the change is judged); read outside the DB transaction
            double? spBefore = null;
            if (p.SpSignalId is { } spId)
                spBefore = (await ReadAsync(_s.Signals.Single(x => x.Id == spId).Code, t.T, ct).ConfigureAwait(false))?.Value;

            return _rt.Run(u =>
            {
                var tid = u.AddTrigger(new NewTrigger(p.Id, sig.Id, sig.EquipmentId, p.DetectorId, t));
                var pending = u.ListEvents(new EventFilter(Pending: true, ParamId: p.Id, Limit: 50))
                    .Where(e => Math.Abs((t.T - e.T).TotalSeconds) <= window)
                    .OrderBy(e => e.T).FirstOrDefault();
                if (pending != null)
                {
                    u.AttachTrigger(pending.Id, tid);
                    return (tid, pending.Id, true);
                }
                var eid = u.CreateEvent(new NewEvent(p.Id, t.Dir, t.T, new[] { tid }, CheckDue: t.T.AddSeconds(settle), SpBefore: spBefore));
                return (tid, eid, false);
            });
        }

        // -------------------------------------------------------------- check

        public async Task<List<CheckOutcome>> CheckDueAsync(CancellationToken ct, int limit = 100)
        {
            var outcomes = new List<CheckOutcome>();
            foreach (var e in _rt.DueEvents(_now(), limit))
                outcomes.Add(await CheckAsync(e, ct).ConfigureAwait(false));
            return outcomes;
        }

        public async Task<CheckOutcome> CheckAsync(EvEvent e, CancellationToken ct)
        {
            var now = _now();
            var p = ParamById(e.ParamId);
            var g = GroupOf(p);
            var settle = Obj(p.SettleJson);
            var severity = Obj(p.SeverityJson);
            var triggers = _rt.TriggersOf(e.Id);
            var errors = new List<string>();
            var testEvent = CbTestOverlay.IsTestEvent(e.Id);

            // SP now
            double? spNow = null;
            if (p.SpSignalId is { } spId)
            {
                var spCode = _s.Signals.Single(x => x.Id == spId).Code;
                spNow = (await ReadAsync(spCode, now, ct).ConfigureAwait(false))?.Value;
                if (spNow is null) errors.Add($"{spCode}: {_input.LastError(spCode)}");
            }

            // PV now (equipment: its pv signal; group: aggregate of members' pv_role signals)
            List<MemberView>? members = null;
            double? pvNow;
            double? sigmaHat = Combine(triggers.Select(t => t.Sigma));
            if (g is null)
            {
                var pvCode = _s.Signals.Single(x => x.Id == p.PvSignalId).Code;
                pvNow = (await ReadAsync(pvCode, now, ct).ConfigureAwait(false))?.Value;
                if (pvNow is null) errors.Add($"{pvCode}: {_input.LastError(pvCode)}");
            }
            else
            {
                members = new List<MemberView>();
                foreach (var m in _s.GroupMembers.Where(x => x.GroupId == g.Id).OrderBy(x => x.Position, StringComparer.Ordinal))
                {
                    var sig = _s.Signals.First(x => x.EquipmentId == m.EquipmentId && x.Role == p.PvRole);
                    var after = (await ReadAsync(sig.Code, now, ct).ConfigureAwait(false))?.Value;
                    if (after is null) errors.Add($"{sig.Code}: {_input.LastError(sig.Code)}");
                    var last = triggers.Where(t => t.EquipmentId == m.EquipmentId).OrderBy(t => t.T).ThenBy(t => t.Id).LastOrDefault();
                    // a member that did not trigger did not change → its value before = its value now
                    var first = triggers.Where(t => t.EquipmentId == m.EquipmentId).OrderBy(t => t.T).ThenBy(t => t.Id).FirstOrDefault();
                    members.Add(new MemberView(m.Position, m.EquipmentId, first?.Before ?? after, after, last?.Dir, last?.Sigma));
                }
                pvNow = CbFactsBuilder.Total(members, m => m.After, g.Aggregate, g.ActiveOn);
            }

            var tolSrc = p.ToleranceSourceId is { } ts && _tolerances.TryGetValue(ts, out var tt) ? tt : null;
            var tol = tolSrc?.Of(sigmaHat, spNow);
            var groupTol = tolSrc?.Of(sigmaHat, null);

            // open case of this param (another one than the event's own)
            var open = _rt.GetOpenCase(p.Id);
            char? caseDir = null;
            double? caseTotalBefore = null;
            if (open != null && open.OpenEventId != e.Id && _rt.GetEvent(open.OpenEventId) is { } oe)
            {
                caseDir = oe.Dir;
                if (oe.FactsJson != null && JsonNode.Parse(oe.FactsJson) is JsonObject of
                    && of["group_total_before"] is JsonValue tbv && tbv.TryGetValue<double>(out var tbd))
                    caseTotalBefore = tbd;
            }

            var facts = CbFactsBuilder.Build(new FactsInput(
                e.Dir, e.CheckTries, Int(settle, "max_tries", 0), p.SpSignalId is not null,
                e.SpBefore, spNow, pvNow, tol, caseDir, members, g?.Aggregate, g?.ActiveOn, groupTol, caseTotalBefore));

            // equipment scope: the group the equipment is a member of (with active_on) gives its on/off state + position
            var eq = p.EquipmentId is { } eqId ? _s.Equipment.SingleOrDefault(x => x.Id == eqId) : null;
            CbGroupMemberRow? membership = null;
            CbGroupRow? memberGroup = null;
            if (g is null && eq is not null)
            {
                var ms = _s.GroupMembers.Where(m => m.EquipmentId == eq.Id)
                    .Select(m => (M: m, G: _s.Groups.Single(x => x.Id == m.GroupId)))
                    .Where(x => x.G.ActiveOn is not null).ToList();
                if (ms.Count == 1) (membership, memberGroup) = ms[0];
                else if (ms.Count > 1)
                    errors.Add($"equipment {eq.Code} is in {ms.Count} groups with active_on ({string.Join(", ", ms.Select(x => x.G.Code))}): was_active/is_active not set");
                var before = triggers.OrderBy(t => t.T).ThenBy(t => t.Id).FirstOrDefault()?.Before;
                // test mode: the pump's real state does not matter — it counts as running before the injected value,
                // so a fake below active_on says "stopped" and one above it says "changed" (real events use the real value)
                if (testEvent && memberGroup?.ActiveOn is { } on) before = Math.Max(before ?? on, on);
                facts = CbFactsBuilder.WithSelfActive(facts, before, pvNow, memberGroup?.ActiveOn);
            }

            var ruleset = p.RulesetId is { } rsId ? _s.Rulesets.Single(r => r.Id == rsId) : null;
            var rules = ruleset is null ? new List<CbRule>() : CbRuleEngine.Load(_s, ruleset.Id);
            var defaultThen = p.DefaultThenJson is { } dt ? JsonNode.Parse(dt) as JsonObject : null;
            var context = new Dictionary<string, string?>(StringComparer.Ordinal)
            {
                ["dir"] = e.Dir.ToString(),
                ["param"] = p.Code,
                ["group"] = g?.Code ?? memberGroup?.Code,
                ["equipment"] = eq?.Code,
                ["equipment_name"] = eq?.Name,
                ["position"] = membership?.Position,
                ["severity_by_dir"] = severity["by_dir"] is JsonObject bd && bd[e.Dir.ToString()] is JsonValue sv
                                      && sv.TryGetValue<string>(out var sev) ? sev : null,
            };
            var verdict = CbRuleEngine.Evaluate(rules, defaultThen, facts.ToMatchMap(), context);
            var factsJson = FactsDocument(facts, spNow, pvNow, tol, sigmaHat, members, errors, verdict, ruleset, testEvent);

            if (verdict.Retry)
            {
                var retrySec = Int(settle, "retry_sec", Int(settle, "settle_sec", 0));
                _rt.Run(u =>
                {
                    u.Reschedule(e.Id, now.AddSeconds(Math.Max(1, retrySec)));
                    u.SetFacts(e.Id, factsJson);
                });
                return new CheckOutcome(e.Id, "retry", verdict, facts, $"retry #{e.CheckTries + 1}");
            }

            var caseOutcome = _rt.Run(u =>
            {
                u.ApplyVerdict(e.Id, new EventVerdict(
                    verdict.Status, verdict.Check, verdict.Cause, verdict.Severity, verdict.RuleId,
                    FactsJson: factsJson, SpAfter: spNow, Pv: pvNow, Tol: tol,
                    CaseAction: verdict.CaseAction, RulesetVersion: ruleset?.Version), By);
                return _cases?.Apply(u, e.Id);
            });
            return new CheckOutcome(e.Id, "verdict", verdict, facts, null, caseOutcome);
        }

        /// <summary>σ̂ of several triggers (independent lines/pumps): √Σσ̂².</summary>
        private static double? Combine(IEnumerable<double> sigmas)
        {
            var l = sigmas.ToList();
            return l.Count == 0 ? null : Math.Sqrt(l.Sum(s => s * s));
        }

        private static string FactsDocument(CbFacts f, double? spNow, double? pvNow, double? tol, double? sigmaHat,
            List<MemberView>? members, List<string> errors, CbVerdict v, CbRulesetRow? rs, bool test = false)
        {
            var o = new JsonObject();
            if (test) o["test_mode"] = true;   // injected value (LabVenture SCADA tab); was_active forced on
            foreach (var (k, val) in f.ToMatchMap())
                o[k] = val switch { null => null, bool b => b, int i => i, string s => s, _ => JsonValue.Create(val.ToString()) };
            o["sp_now"] = spNow;
            o["pv_now"] = pvNow;
            o["tol"] = tol;
            o["sigma_hat"] = sigmaHat;
            if (f.GroupTotalBefore is not null || f.GroupTotalAfter is not null)
            {
                o["group_total_before"] = f.GroupTotalBefore;
                o["group_total_after"] = f.GroupTotalAfter;
            }
            if (members != null)
                o["members"] = new JsonArray(members.Select(m => (JsonNode)new JsonObject
                {
                    ["position"] = m.Position, ["before"] = m.Before, ["after"] = m.After,
                    ["trigger_dir"] = m.TriggerDir?.ToString(), ["sigma_hat"] = m.SigmaHat,
                }).ToArray());
            if (v.Title is not null) o["title"] = v.Title;
            if (v.Playlist is { Count: > 0 } pl) o["playlist"] = new JsonArray(pl.Select(x => (JsonNode)JsonValue.Create(x)!).ToArray());
            o["rule"] = v.RuleCode; // null + a status = default_then
            o["ruleset"] = rs?.Code;
            o["ruleset_version"] = rs?.Version;
            if (v.Unresolved.Count > 0) o["unresolved"] = new JsonArray(v.Unresolved.Select(x => (JsonNode)JsonValue.Create(x)!).ToArray());
            if (errors.Count > 0) o["input_errors"] = new JsonArray(errors.Select(x => (JsonNode)JsonValue.Create(x)!).ToArray());
            return o.ToJsonString(FactsJson);
        }
    }
}
