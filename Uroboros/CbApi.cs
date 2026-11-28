#nullable enable
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

namespace Uroboros
{
    // =====================================================================================
    // Connector box — HTTP API (design 07 §3.2, §8 step 7).
    //
    // Consumer = BellBeast (the operator frontend). Browsers never call Uroboros: BellBeast maps its own
    // /api/* routes (pub / page / user / admin groups, view tokens, cookies) and forwards server-side to
    // http://localhost:8888, passing status, body and query string through unchanged. Hence:
    //   • every response is self-describing JSON, snake_case, { ok, error, message } on failure
    //     (same family as /api/alarm/active), so BellBeast can relay it without reshaping;
    //   • who did it (ack / close / config edit) comes from BellBeast's signed-in user, sent as `by`
    //     in the body — Uroboros has no login of its own and trusts its only caller;
    //   • optimistic concurrency for config edits travels in the query string (?rev=), because the
    //     BellBeast GET/POST relays forward the query string but not request headers;
    //   • times: `*_ms` = unix ms UTC (sort / chart), plain fields = ISO 8601 with the server's offset.
    // Routing is pure (CbApi.Handle) so it is tested without HttpListener; CbHandlers adapts it.
    // =====================================================================================

    public sealed record CbApiResponse(int Status, string Body, IReadOnlyDictionary<string, string> Headers);

    /// <summary>
    /// Latest detector samples per param/signal, published by the box runner (step 8) and read by
    /// GET /api/cb/monitor. Bounded ring per signal; empty until a runner publishes.
    /// </summary>
    public sealed class CbMonitorBoard
    {
        public static CbMonitorBoard Shared { get; } = new();

        /// <summary>Samples kept per signal (a day of 1-minute polls).</summary>
        public const int Capacity = 1440;

        private readonly ConcurrentDictionary<(string Param, string Signal), Queue<DetectorSample>> _rings = new();
        public DateTimeOffset? LastPublishAt { get; private set; }

        public void Publish(string paramCode, string signalCode, DetectorSample s)
        {
            var q = _rings.GetOrAdd((paramCode, signalCode), _ => new Queue<DetectorSample>());
            lock (q)
            {
                q.Enqueue(s);
                while (q.Count > Capacity) q.Dequeue();
            }
            LastPublishAt = DateTimeOffset.UtcNow;
        }

        public IReadOnlyList<(string Signal, IReadOnlyList<DetectorSample> Samples)> Of(string paramCode, int n)
            => _rings.Where(kv => kv.Key.Param == paramCode).OrderBy(kv => kv.Key.Signal, StringComparer.Ordinal)
                .Select(kv => { lock (kv.Value) return (kv.Key.Signal, (IReadOnlyList<DetectorSample>)kv.Value.TakeLast(Math.Max(1, n)).ToList()); })
                .ToList();

        public IReadOnlyList<string> Params => _rings.Keys.Select(k => k.Param).Distinct().OrderBy(x => x, StringComparer.Ordinal).ToList();

        public void Clear() { _rings.Clear(); LastPublishAt = null; }
    }

    public sealed class CbApi
    {
        public const string Prefix = "/api/cb";

        public static readonly JsonSerializerOptions JsonOpts = new()
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
            DefaultIgnoreCondition = JsonIgnoreCondition.Never,
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        /// <summary>Entity name in the URL = list name in cb_config.json.</summary>
        public static readonly string[] Entities =
            { "slot_types", "sources", "equipment", "signals", "groups", "detectors", "rulesets", "sinks", "params" };

        private static readonly object WriteGate = new();

        private readonly CbRegistryStore _reg;
        private readonly CbRuntimeStore _rt;
        private readonly CbMonitorBoard _board;
        private readonly Func<DateTimeOffset> _now;

        public CbApi(CbRegistryStore registry, CbRuntimeStore runtime, CbMonitorBoard? board = null, Func<DateTimeOffset>? now = null)
        {
            _reg = registry;
            _rt = runtime;
            _board = board ?? CbMonitorBoard.Shared;
            _now = now ?? (() => DateTimeOffset.Now);
        }

        public static bool Owns(string path)
            => path.Equals(Prefix, StringComparison.OrdinalIgnoreCase) || path.StartsWith(Prefix + "/", StringComparison.OrdinalIgnoreCase);

        // ================================================================== router

        public CbApiResponse Handle(string method, string path, IReadOnlyDictionary<string, string> query, string? body)
        {
            try
            {
                method = method.ToUpperInvariant();
                var seg = path.Substring(Math.Min(path.Length, Prefix.Length)).Trim('/')
                    .Split('/', StringSplitOptions.RemoveEmptyEntries).Select(Uri.UnescapeDataString).ToArray();
                var q = new Q(query);

                if (seg.Length == 0) return Index();
                switch (seg[0])
                {
                    case "config":
                        if (seg.Length == 1 && method == "GET") return Raw(200, _reg.ExportJson(), RevHeaders(_reg.ExportJson()));
                        if (seg.Length == 2 && seg[1] == "import" && method == "POST") return Import(body, q.Bool("dry"), q.Str("rev"));
                        break;
                    case "schema":
                        if (method == "GET") return Schemas(seg.Length > 1 ? seg[1] : null);
                        break;
                    case "rules":
                        if (seg.Length == 2 && seg[1] == "test" && method == "POST") return RuleTest(body);
                        if (seg.Length == 1 && method == "GET") return Rules(q.Str("ruleset"));
                        if (seg.Length == 3) return RuleItem(method, seg[1], seg[2], body, q);
                        break;
                    case "events":
                        if (seg.Length == 1 && method == "GET") return Events(q);
                        if (seg.Length >= 2 && !long.TryParse(seg[1], NumberStyles.None, CultureInfo.InvariantCulture, out _))
                            return Err(400, "bad_id", $"event id must be a number, got '{seg[1]}'");
                        if (seg.Length == 2 && method == "GET") return Event(long.Parse(seg[1], CultureInfo.InvariantCulture));
                        if (seg.Length == 3 && seg[2] == "ack" && method == "POST") return Ack(long.Parse(seg[1], CultureInfo.InvariantCulture), body);
                        break;
                    case "cases":
                        if (seg.Length == 1 && method == "GET") return Cases(q);
                        if (seg.Length >= 2 && !long.TryParse(seg[1], NumberStyles.None, CultureInfo.InvariantCulture, out _))
                            return Err(400, "bad_id", $"case id must be a number, got '{seg[1]}'");
                        if (seg.Length == 2 && method == "GET") return Case(long.Parse(seg[1], CultureInfo.InvariantCulture));
                        if (seg.Length == 3 && seg[2] == "close" && method == "POST") return CloseCase(long.Parse(seg[1], CultureInfo.InvariantCulture), body);
                        break;
                    case "summary":
                        if (seg.Length == 1 && method == "GET") return Summary();
                        break;
                    case "monitor":
                        if (method == "GET") return seg.Length == 1 ? MonitorIndex() : Monitor(seg[1], q.Int("n", 120, 1, CbMonitorBoard.Capacity));
                        break;
                    case "test":
                        if (seg.Length == 2 && seg[1] == "signal")
                        {
                            if (method == "GET") return TestSignals();
                            if (method == "POST") return TestInject(body);
                            if (method == "DELETE") return TestClear(q.Str("signal"));
                        }
                        break;
                    default:
                        if (Entities.Contains(seg[0]))
                        {
                            if (seg.Length == 1 && method == "GET") return EntityList(seg[0]);
                            if (seg.Length == 2) return EntityItem(method, seg[0], seg[1], body, q);
                        }
                        return Err(404, "not_found", $"no route {path}");
                }
                return Err(405, "method_not_allowed", $"{method} {path} is not supported");
            }
            catch (ApiError e)
            {
                return Err(e.Status, e.Code, e.Message);
            }
            catch (Exception ex) when (ex is Microsoft.Data.Sqlite.SqliteException or IOException or InvalidOperationException)
            {
                return Err(500, "cb_error", ex.Message);
            }
        }

        private CbApiResponse Index() => Ok(new
        {
            ok = true,
            routes = new[]
            {
                "GET /api/cb/config", "POST /api/cb/config/import?dry=1&rev=", "GET /api/cb/schema[/{slot_type}]",
                "GET /api/cb/{entity}", "GET|PUT|DELETE /api/cb/{entity}/{code}?dry=1&rev=",
                "GET /api/cb/rules?ruleset=", "GET|PUT|DELETE /api/cb/rules/{ruleset}/{code}?dry=1&rev=", "POST /api/cb/rules/test",
                "GET /api/cb/events?state=&status=&severity=&param=&group=&since=&limit=", "GET /api/cb/events/{id}", "POST /api/cb/events/{id}/ack",
                "GET /api/cb/cases?state=&param=&since=&limit=", "GET /api/cb/cases/{id}", "POST /api/cb/cases/{id}/close",
                "GET /api/cb/summary", "GET /api/cb/monitor", "GET /api/cb/monitor/{param}?n=",
                "GET|POST /api/cb/test/signal", "DELETE /api/cb/test/signal?signal=",
            },
            entities = Entities,
        });

        // ================================================================== config + schema

        private CbApiResponse Import(string? body, bool dry, string? rev)
        {
            if (string.IsNullOrWhiteSpace(body)) throw new ApiError(400, "empty_body", "send the whole cb_config.json as the body");
            lock (WriteGate)
            {
                CheckRev(rev);
                var r = _reg.Import(body, dry);
                return ImportResult(r, null, null);
            }
        }

        private CbApiResponse Schemas(string? slotType)
        {
            var dir = _reg.ConfigDir;
            JsonNode? Load(string p) => File.Exists(p) ? JsonNode.Parse(File.ReadAllText(p)) : null;
            var s = _reg.Load();
            if (slotType is null)
                return Ok(new
                {
                    ok = true,
                    config = Load(Path.Combine(dir, CbRegistryStore.ConfigSchemaFile)),
                    slot_types = s.SlotTypes.Select(t => new
                    {
                        code = t.Code, kind = t.Kind, schema_file = t.SchemaFile, description = t.Description,
                        schema = Load(Path.Combine(dir, CbRegistryStore.SlotSchemaDir, t.SchemaFile)),
                    }),
                });
            var st = s.SlotTypes.SingleOrDefault(t => t.Code == slotType)
                     ?? throw new ApiError(404, "not_found", $"slot type '{slotType}' not in registry");
            return Ok(new { ok = true, code = st.Code, kind = st.Kind, schema = Load(Path.Combine(dir, CbRegistryStore.SlotSchemaDir, st.SchemaFile)) });
        }

        // ================================================================== per-entity CRUD (whole-config import underneath)

        private CbApiResponse EntityList(string entity)
        {
            var json = _reg.ExportJson();
            var items = JsonNode.Parse(json)![entity];
            return Ok(new { ok = true, entity, rev = Rev(json), items }, RevHeaders(json));
        }

        private CbApiResponse EntityItem(string method, string entity, string code, string? body, Q q)
        {
            if (method == "GET")
            {
                var json = _reg.ExportJson();
                var item = Find(JsonNode.Parse(json)![entity]!.AsArray(), code)
                           ?? throw new ApiError(404, "not_found", $"{entity} '{code}' not found");
                return Ok(new { ok = true, entity, rev = Rev(json), item }, RevHeaders(json));
            }
            if (method is not ("PUT" or "DELETE")) throw new ApiError(405, "method_not_allowed", $"{method} not supported here");

            JsonObject? incoming = null;
            if (method == "PUT")
            {
                incoming = ParseObject(body);
                if (incoming["code"] is JsonValue cv && cv.TryGetValue<string>(out var bc) && bc != code)
                    throw new ApiError(400, "code_mismatch", $"body code '{bc}' differs from URL code '{code}' (renaming = DELETE + PUT)");
                incoming["code"] = code;
            }

            return Mutate(q, entity, root =>
            {
                var arr = root[entity]!.AsArray();
                var idx = IndexOf(arr, code);
                if (method == "DELETE")
                {
                    if (idx < 0) throw new ApiError(404, "not_found", $"{entity} '{code}' not found");
                    arr.RemoveAt(idx);
                    return (null, -1);
                }
                // a ruleset PUT without "rules" keeps the rules it has
                if (entity == "rulesets" && incoming!["rules"] is null && idx >= 0)
                    incoming["rules"] = arr[idx]!["rules"]!.DeepClone();
                if (entity == "rulesets" && incoming!["rules"] is null) incoming["rules"] = new JsonArray();
                if (idx >= 0) arr[idx] = incoming; else { arr.Add(incoming); idx = arr.Count - 1; }
                return (incoming, idx);
            }, (e, idx) => $"$.{e}[{idx.ToString(CultureInfo.InvariantCulture)}]");
        }

        private CbApiResponse Rules(string? ruleset)
        {
            var json = _reg.ExportJson();
            var sets = JsonNode.Parse(json)!["rulesets"]!.AsArray();
            var items = new JsonArray();
            foreach (var rs in sets)
            {
                var rc = rs!["code"]!.GetValue<string>();
                if (ruleset != null && rc != ruleset) continue;
                foreach (var r in rs["rules"]!.AsArray())
                {
                    var o = r!.DeepClone().AsObject();
                    o.Insert(0, "ruleset", rc);
                    o.Insert(1, "ruleset_version", rs["version"]!.DeepClone());
                    items.Add(o);
                }
            }
            if (ruleset != null && !sets.Any(s => s!["code"]!.GetValue<string>() == ruleset))
                throw new ApiError(404, "not_found", $"ruleset '{ruleset}' not found");
            return Ok(new { ok = true, rev = Rev(json), items }, RevHeaders(json));
        }

        private CbApiResponse RuleItem(string method, string ruleset, string code, string? body, Q q)
        {
            if (method == "GET")
            {
                var json = _reg.ExportJson();
                var rs = Find(JsonNode.Parse(json)!["rulesets"]!.AsArray(), ruleset) ?? throw new ApiError(404, "not_found", $"ruleset '{ruleset}' not found");
                var item = Find(rs["rules"]!.AsArray(), code) ?? throw new ApiError(404, "not_found", $"rule '{ruleset}/{code}' not found");
                return Ok(new { ok = true, ruleset, rev = Rev(json), item }, RevHeaders(json));
            }
            if (method is not ("PUT" or "DELETE")) throw new ApiError(405, "method_not_allowed", $"{method} not supported here");

            JsonObject? incoming = null;
            if (method == "PUT")
            {
                incoming = ParseObject(body);
                if (incoming["code"] is JsonValue cv && cv.TryGetValue<string>(out var bc) && bc != code)
                    throw new ApiError(400, "code_mismatch", $"body code '{bc}' differs from URL code '{code}'");
                incoming["code"] = code;
            }

            var rsIndex = -1;
            return Mutate(q, "rules", root =>
            {
                var sets = root["rulesets"]!.AsArray();
                rsIndex = IndexOf(sets, ruleset);
                if (rsIndex < 0) throw new ApiError(404, "not_found", $"ruleset '{ruleset}' not found");
                var rules = sets[rsIndex]!["rules"]!.AsArray();
                var idx = IndexOf(rules, code);
                if (method == "DELETE")
                {
                    if (idx < 0) throw new ApiError(404, "not_found", $"rule '{ruleset}/{code}' not found");
                    rules.RemoveAt(idx);
                    return (null, -1);
                }
                if (idx >= 0) rules[idx] = incoming; else { rules.Add(incoming); idx = rules.Count - 1; }
                return (incoming, idx);
            }, (_, idx) => $"$.rulesets[{rsIndex.ToString(CultureInfo.InvariantCulture)}].rules[{idx.ToString(CultureInfo.InvariantCulture)}]");
        }

        /// <summary>
        /// Every edit = export → change one item → whole import (schema + FK + log guard, one transaction).
        /// Errors on the edited item also get an item-relative path for the form that sent it.
        /// </summary>
        private CbApiResponse Mutate(Q q, string entity, Func<JsonObject, (JsonObject? Item, int Index)> change, Func<string, int, string> itemPath)
        {
            lock (WriteGate)
            {
                var current = _reg.ExportJson();
                CheckRev(q.Str("rev"), current);
                var root = JsonNode.Parse(current)!.AsObject();
                var (item, idx) = change(root);
                var r = _reg.Import(root.ToJsonString(), q.Bool("dry"));
                return ImportResult(r, item, idx >= 0 ? itemPath(entity, idx) : null);
            }
        }

        private CbApiResponse ImportResult(CbImportResult r, JsonObject? item, string? itemPrefix)
        {
            if (!r.Ok)
                return Json(400, new
                {
                    ok = false,
                    error = "invalid",
                    message = $"{r.Errors.Count.ToString(CultureInfo.InvariantCulture)} problem(s); nothing was changed",
                    dry_run = r.DryRun,
                    errors = r.Errors.Select(e => new
                    {
                        path = e.Path,
                        item_path = itemPrefix != null && e.Path.StartsWith(itemPrefix, StringComparison.Ordinal)
                                    && (e.Path.Length == itemPrefix.Length || e.Path[itemPrefix.Length] is '.' or '[')
                            ? "$" + e.Path.Substring(itemPrefix.Length) : null,
                        message = e.Message,
                    }),
                });
            var json = _reg.ExportJson();
            return Ok(new { ok = true, dry_run = r.DryRun, rev = Rev(json), counts = r.Counts, item }, RevHeaders(json));
        }

        private void CheckRev(string? rev, string? currentJson = null)
        {
            if (string.IsNullOrEmpty(rev)) return;
            var cur = Rev(currentJson ?? _reg.ExportJson());
            if (!string.Equals(rev, cur, StringComparison.OrdinalIgnoreCase))
                throw new ApiError(409, "rev_conflict", $"registry changed since rev {rev} (now {cur}); reload and apply the edit again");
        }

        /// <summary>Short content hash of the exported registry (changes on any edit).</summary>
        public static string Rev(string exportJson)
            => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(exportJson)), 0, 8).ToLowerInvariant();

        private static Dictionary<string, string> RevHeaders(string exportJson)
            => new() { ["ETag"] = "\"" + Rev(exportJson) + "\"" };

        // ================================================================== rules test

        private CbApiResponse RuleTest(string? body)
        {
            var b = ParseObject(body);
            var s = _reg.Load();
            var paramCode = Str(b, "param");
            var rsCode = Str(b, "ruleset");
            var dirText = Str(b, "dir") ?? "-";
            if (dirText is not ("+" or "-")) throw new ApiError(400, "bad_dir", "dir must be \"+\" or \"-\"");

            CbParamRow? p = null;
            if (paramCode != null)
                p = s.Params.SingleOrDefault(x => x.Code == paramCode) ?? throw new ApiError(404, "not_found", $"param '{paramCode}' not found");
            var rs = rsCode != null
                ? s.Rulesets.SingleOrDefault(r => r.Code == rsCode) ?? throw new ApiError(404, "not_found", $"ruleset '{rsCode}' not found")
                : p != null ? (p.RulesetId is { } prs ? s.Rulesets.Single(r => r.Id == prs) : null) // null = param without rules
                : throw new ApiError(400, "param_or_ruleset", "send param (uses its ruleset + default_then + severity) or ruleset");

            var facts = new Dictionary<string, object?>(StringComparer.Ordinal);
            var known = new CbFacts(null, null, null, null, null, null, false, null, 0, null, null, null, null, null, null).ToMatchMap().Keys.ToHashSet();
            var unknown = new List<string>();
            if (b["facts"] is JsonObject fo)
                foreach (var (k, v) in fo)
                {
                    if (!known.Contains(k)) unknown.Add(k);
                    facts[k] = v switch
                    {
                        null => null,
                        JsonValue jv when jv.TryGetValue<bool>(out var bv) => bv,
                        JsonValue jv when jv.TryGetValue<string>(out var sv) => sv,
                        JsonValue jv when jv.TryGetValue<double>(out var dv) => dv,
                        _ => throw new ApiError(400, "bad_fact", $"fact '{k}' must be true/false, a string, a number or null"),
                    };
                }

            var severityByDir = p?.SeverityJson is { } sj && JsonNode.Parse(sj) is JsonObject so && so["by_dir"] is JsonObject bd
                                && bd[dirText] is JsonValue sev && sev.TryGetValue<string>(out var sevs) ? sevs : null;
            var ctx = new Dictionary<string, string?>(StringComparer.Ordinal)
            {
                ["dir"] = dirText, ["param"] = p?.Code, ["severity_by_dir"] = severityByDir,
            };
            // equipment placeholders as the checker fills them ({equipment_name}, {position}, {group})
            if (p?.EquipmentId is { } eqId && s.Equipment.SingleOrDefault(x => x.Id == eqId) is { } eq)
            {
                ctx["equipment"] = eq.Code;
                ctx["equipment_name"] = eq.Name;
                var mem = s.GroupMembers.Where(m => m.EquipmentId == eq.Id)
                    .Select(m => (M: m, G: s.Groups.Single(x => x.Id == m.GroupId))).Where(x => x.G.ActiveOn is not null).ToList();
                if (mem.Count == 1) { ctx["position"] = mem[0].M.Position; ctx["group"] = mem[0].G.Code; }
            }
            else if (p?.GroupId is { } gid) ctx["group"] = s.Groups.SingleOrDefault(x => x.Id == gid)?.Code;
            var rules = rs is null ? new List<CbRule>() : CbRuleEngine.Load(s, rs.Id);
            // a param's default_then only when testing the param itself (not another ruleset picked for it)
            var defaultThen = rsCode is null && p?.DefaultThenJson is { } dt ? JsonNode.Parse(dt) as JsonObject : null;
            var verdict = CbRuleEngine.Evaluate(rules, defaultThen, facts, ctx);
            // every rule in ord order: which `when` keys did not hold (null fact = not applicable = fails)
            var trace = s.Rules.Where(r => rs != null && r.RulesetId == rs.Id).OrderBy(r => r.Ord).Select(r =>
            {
                var when = JsonNode.Parse(r.WhenJson)!.AsObject();
                var failed = when.Where(kv => !(facts.TryGetValue(kv.Key, out var f) && CbRuleEngine.FactMatches(f, kv.Value)))
                                 .Select(kv => kv.Key).ToList();
                return new { rule = r.Code, ord = r.Ord, enabled = r.Enabled, holds = failed.Count == 0, chosen = r.Id == verdict.RuleId, failed_on = failed };
            });
            return Ok(new
            {
                ok = true,
                ruleset = rs?.Code,
                ruleset_version = rs?.Version,
                param = p?.Code,
                dir = dirText,
                matched_rule = verdict.RuleCode,
                used_default_then = verdict.RuleCode is null && defaultThen is not null,
                verdict = new
                {
                    status = verdict.Status, check = verdict.Check, cause = verdict.Cause, severity = verdict.Severity,
                    @case = verdict.CaseAction, retry = verdict.Retry, unresolved = verdict.Unresolved,
                    title = verdict.Title, playlist = verdict.Playlist, hold_sec = verdict.HoldSec, announces = verdict.Announces,
                },
                unknown_facts = unknown,
                trace,
            });
        }

        // ================================================================== events

        private static readonly string[] EventStates = { "pending", "decided", "unacked", "acked" };

        private CbApiResponse Events(Q q)
        {
            var s = _reg.Load();
            var state = q.Str("state");
            if (state != null && !EventStates.Contains(state))
                throw new ApiError(400, "bad_state", $"state must be one of {string.Join(", ", EventStates)}");
            var f = new EventFilter(
                Status: q.Str("status"),
                Pending: state switch { "pending" => true, "decided" or "unacked" or "acked" => false, _ => null },
                ParamId: q.Str("param") is { } pc ? (s.Params.SingleOrDefault(x => x.Code == pc)?.Id ?? throw new ApiError(404, "not_found", $"param '{pc}' not found")) : null,
                GroupId: q.Str("group") is { } gc ? (s.Groups.SingleOrDefault(x => x.Code == gc)?.Id ?? throw new ApiError(404, "not_found", $"group '{gc}' not found")) : null,
                Since: q.Time("since"),
                Acked: state switch { "unacked" => false, "acked" => true, _ => null },
                Limit: q.Int("limit", 100, 1, 1000),
                Severity: q.Str("severity"));
            var names = new Names(s);
            var items = _rt.ListEvents(f).Select(e => EventDto(e, names)).ToList();
            return Ok(new { ok = true, now = Iso(_now()), count = items.Count, items });
        }

        private CbApiResponse Event(long id)
        {
            var e = _rt.GetEvent(id) ?? throw new ApiError(404, "not_found", $"event {id.ToString(CultureInfo.InvariantCulture)} not found");
            var s = _reg.Load();
            var names = new Names(s);
            var c = e.CaseId is { } cid ? _rt.GetCase(cid) : null;
            return Ok(new
            {
                ok = true,
                item = EventDto(e, names),
                facts = e.FactsJson is null ? null : JsonNode.Parse(e.FactsJson),
                triggers = _rt.TriggersOf(id).Select(t => new
                {
                    id = t.Id, signal = names.Signal(t.SignalId), equipment = names.Equipment(t.EquipmentId), dir = t.Dir.ToString(),
                    t = Iso(t.T), t_ms = t.T.ToUnixTimeMilliseconds(), before = t.Before, at = t.At, z = t.Z, sigma = t.Sigma,
                }),
                @case = c is null ? null : CaseDto(c, names, null),
                audit = _rt.AuditOf(eventId: id).Select(AuditDto),
            });
        }

        private CbApiResponse Ack(long id, string? body)
        {
            var b = ParseObject(body, allowEmpty: true);
            var by = By(b);
            if (_rt.GetEvent(id) is null) throw new ApiError(404, "not_found", $"event {id.ToString(CultureInfo.InvariantCulture)} not found");
            var acked = _rt.Run(u =>
            {
                var ok = u.Ack(id, by);
                if (ok && Str(b, "note") is { } note) u.Note(id, null, note, by);
                return ok;
            });
            var e = _rt.GetEvent(id)!;
            return Ok(new { ok = true, acked, already_acked = !acked, ack_by = e.AckBy, ack_at = e.AckAt is { } a ? Iso(a) : null });
        }

        private object EventDto(EvEvent e, Names n) => new
        {
            id = e.Id,
            param = n.Param(e.ParamId),
            group = n.Group(e.GroupId),
            dir = e.Dir.ToString(),
            t = Iso(e.T),
            t_ms = e.T.ToUnixTimeMilliseconds(),
            state = e.Status is null ? "pending" : e.AckBy is null ? "unacked" : "acked",
            status = e.Status,
            check = e.CheckResult,
            cause = e.Cause,
            severity = e.Severity,
            rule = n.Rule(e.RuleId),
            ruleset = n.Ruleset(e.RulesetId),
            ruleset_version = e.RulesetVersion,
            sp_before = e.SpBefore,
            sp_after = e.SpAfter,
            pv = e.Pv,
            tol = e.Tol,
            check_due = e.CheckDue is { } d ? Iso(d) : null,
            check_tries = e.CheckTries,
            case_id = e.CaseId,
            case_action = e.CaseAction,
            ack_by = e.AckBy,
            ack_at = e.AckAt is { } a ? Iso(a) : null,
            updated_at = Iso(e.UpdatedAt),
        };

        // ================================================================== cases

        private CbApiResponse Cases(Q q)
        {
            var s = _reg.Load();
            var state = q.Str("state");
            if (state != null && state is not ("open" or "closed")) throw new ApiError(400, "bad_state", "state must be open or closed");
            long? pid = q.Str("param") is { } pc ? (s.Params.SingleOrDefault(x => x.Code == pc)?.Id ?? throw new ApiError(404, "not_found", $"param '{pc}' not found")) : null;
            var names = new Names(s);
            var now = _now();
            var items = _rt.ListCases(state, pid, q.Int("limit", 100, 1, 1000), q.Time("since"))
                .Select(c => CaseDto(c, names, now)).ToList();
            return Ok(new { ok = true, now = Iso(now), count = items.Count, items });
        }

        private CbApiResponse Case(long id)
        {
            var c = _rt.GetCase(id) ?? throw new ApiError(404, "not_found", $"case {id.ToString(CultureInfo.InvariantCulture)} not found");
            var names = new Names(_reg.Load());
            return Ok(new
            {
                ok = true,
                item = CaseDto(c, names, _now()),
                events = _rt.CaseEvents(id).Select(ce =>
                {
                    var e = _rt.GetEvent(ce.EventId)!;
                    return new { role = ce.Role, equipment = names.Equipment(ce.EquipmentId), @event = EventDto(e, names) };
                }),
                audit = _rt.AuditOf(caseId: id).Select(AuditDto),
            });
        }

        private CbApiResponse CloseCase(long id, string? body)
        {
            var b = ParseObject(body, allowEmpty: true);
            var by = By(b);
            var c = _rt.GetCase(id) ?? throw new ApiError(404, "not_found", $"case {id.ToString(CultureInfo.InvariantCulture)} not found");
            if (c.State != "open") throw new ApiError(409, "already_closed", $"case {id.ToString(CultureInfo.InvariantCulture)} is already closed ({c.CloseReason})");
            var closed = new CbCaseBox(_reg.Load()).CloseByOperator(_rt, id, by, Str(b, "note"));
            return Ok(new { ok = true, item = CaseDto(closed, new Names(_reg.Load()), _now()) });
        }

        private object CaseDto(EvCase c, Names n, DateTimeOffset? now)
        {
            var open = _rt.GetEvent(c.OpenEventId);
            return new
            {
                id = c.Id,
                scope = c.Scope,
                param = n.Param(c.ParamId),
                group = n.Group(c.GroupId),
                state = c.State,
                t_open = Iso(c.TOpen),
                t_open_ms = c.TOpen.ToUnixTimeMilliseconds(),
                t_close = c.TClose is { } tc ? Iso(tc) : null,
                duration_sec = c.DurationSec,
                // still open: how long so far (for a live timer on the card)
                age_sec = c.State == "open" && now is { } nw ? Math.Max(0, (nw - c.TOpen).TotalSeconds) : (double?)null,
                close_reason = c.CloseReason,
                open_event_id = c.OpenEventId,
                close_event_id = c.CloseEventId,
                severity = open?.Severity,
                status = open?.Status,
                cause = open?.Cause,
                dir = open?.Dir.ToString(),
            };
        }

        private static object AuditDto(EvAudit a) => new
        {
            id = a.Id, ts = Iso(a.Ts), event_id = a.EventId, case_id = a.CaseId, field = a.Field, old = a.Old, @new = a.New, by = a.By,
        };

        // ================================================================== summary + monitor

        private CbApiResponse Summary()
        {
            var s = _reg.Load();
            var names = new Names(s);
            var now = _now();
            var open = _rt.ListCases("open", null, 1000);
            var unacked = _rt.ListEvents(new EventFilter(Pending: false, Acked: false, Limit: 5000));
            var pending = _rt.ListEvents(new EventFilter(Pending: true, Limit: 5000));
            return Ok(new
            {
                ok = true,
                now = Iso(now),
                params_enabled = s.Params.Count(p => p.Enabled),
                open_cases = open.Count,
                open_cases_by_severity = open.GroupBy(c => _rt.GetEvent(c.OpenEventId)?.Severity ?? "none")
                    .OrderBy(g => g.Key, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.Count()),
                unacked_events = unacked.Count,
                unacked_by_severity = unacked.GroupBy(e => e.Severity ?? "none")
                    .OrderBy(g => g.Key, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.Count()),
                pending_checks = pending.Count,
                monitor_running = _board.LastPublishAt is { } lp && (DateTimeOffset.UtcNow - lp).TotalMinutes < 5,
                monitor_last_publish = _board.LastPublishAt is { } lp2 ? Iso(lp2) : null,
                latest_events = _rt.ListEvents(new EventFilter(Limit: 10)).Select(e => EventDto(e, names)),
                open_case_items = open.Take(20).Select(c => CaseDto(c, names, now)),
            });
        }

        private CbApiResponse MonitorIndex()
        {
            var s = _reg.Load();
            var withSamples = _board.Params;
            var equipment = s.Equipment.ToDictionary(x => x.Id);
            var rulesets = s.Rulesets.ToDictionary(x => x.Id, x => x.Code);
            static double? F(double v) => double.IsFinite(v) ? v : null;
            return Ok(new
            {
                ok = true,
                running = _board.LastPublishAt is { } lp && (DateTimeOffset.UtcNow - lp).TotalMinutes < 5,
                last_publish = _board.LastPublishAt is { } lp2 ? Iso(lp2) : null,
                // one entry per registry param: what it watches + the latest detector sample of each signal
                // (AlarmMonitor table; cbadmin reads code / enabled / has_samples)
                @params = s.Params.Select(p =>
                {
                    var det = s.Detectors.Single(d => d.Id == p.DetectorId);
                    double? k = JsonNode.Parse(det.ParamsJson) is JsonObject dp && dp["k"] is JsonValue kv && kv.TryGetValue<double>(out var kd) ? kd : null;
                    var last = _board.Of(p.Code, 1).ToDictionary(x => x.Signal, x => x.Samples.Count > 0 ? x.Samples[^1] : null);
                    return new
                    {
                        code = p.Code, enabled = p.Enabled, has_samples = withSamples.Contains(p.Code),
                        description = p.Description, scope = p.Scope, group = s.Groups.FirstOrDefault(g => g.Id == p.GroupId)?.Code,
                        detector = det.Code, k, ruleset = p.RulesetId is { } rid ? rulesets[rid] : null,
                        signals = WatchedSignals(s, p).Select(sig =>
                        {
                            var eq = sig.EquipmentId is { } eid && equipment.TryGetValue(eid, out var e) ? e : null;
                            var d = last.TryGetValue(sig.Code, out var ls) ? ls : null;
                            return new
                            {
                                signal = sig.Code, tag = sig.Tag, unit = sig.Unit, equipment = eq?.Code, name = eq?.Name,
                                last = d is null ? null : new
                                {
                                    t = Iso(d.T), t_ms = d.T.ToUnixTimeMilliseconds(), value = d.Value, phase = d.Phase,
                                    center = F(d.Center), eff_sigma = F(d.EffSigma), z = F(d.Z),
                                    outlier = d.Outlier, alarm = d.Alarm, suppressed = d.Suppressed,
                                },
                            };
                        }),
                    };
                }),
            });
        }

        // ================================================================== test mode (LabVenture SCADA tab)

        private static object TestView(CbTestSignalEntry e) => new
        {
            signal = e.Signal, value = e.Value, injected_at = Iso(e.InjectedAt), expires_at = Iso(e.ExpiresAt), note = e.Note,
        };

        /// <summary>Fake values now, cb alarms on the board, and every signal an enabled param watches (what can be faked).</summary>
        private CbApiResponse TestSignals()
        {
            var s = _reg.Load();
            var now = DateTimeOffset.UtcNow;
            var slot = s.SlotTypes.ToDictionary(x => x.Id);
            var sinks = s.Sinks.ToDictionary(x => x.Id);
            var rulesets = s.Rulesets.ToDictionary(x => x.Id, x => x.Code);
            var equipment = s.Equipment.ToDictionary(x => x.Id);
            var watch = s.Params.SelectMany(p => WatchedSignals(s, p).Select(sig => (P: p, Sig: sig))).ToList();
            var signals = watch.GroupBy(x => x.Sig.Code, StringComparer.Ordinal).Select(g =>
            {
                var sig = g.First().Sig;
                var eq = sig.EquipmentId is { } eid && equipment.TryGetValue(eid, out var e) ? e : null;
                var memberOf = eq is null ? null : s.GroupMembers.Where(m => m.EquipmentId == eq.Id)
                    .Select(m => s.Groups.Single(x => x.Id == m.GroupId)).Where(x => x.ActiveOn is not null).Select(x => new { code = x.Code, active_on = x.ActiveOn }).FirstOrDefault();
                var last = g.Select(x => _board.Of(x.P.Code, 1).Where(b => b.Signal == sig.Code).SelectMany(b => b.Samples).LastOrDefault())
                    .FirstOrDefault(x => x != null);
                return new
                {
                    signal = sig.Code, tag = sig.Tag, unit = sig.Unit, equipment = eq?.Code, name = eq?.Name, station = eq?.Station,
                    group = memberOf,
                    last = last is null ? null : new { t = Iso(last.T), value = last.Value },
                    @params = g.Select(x =>
                    {
                        var det = s.Detectors.Single(d => d.Id == x.P.DetectorId);
                        int? forPolls = JsonNode.Parse(det.ParamsJson) is JsonObject dp && dp["for_polls"] is JsonValue fv && fv.TryGetValue<double>(out var fd) ? (int)fd : null;
                        var sink = sinks[x.P.SinkId];
                        return new
                        {
                            code = x.P.Code, enabled = x.P.Enabled, description = x.P.Description,
                            ruleset = x.P.RulesetId is { } rid ? rulesets[rid] : null,
                            sink = sink.Code, sink_type = slot[sink.SlotTypeId].Code, for_polls = forPolls,
                        };
                    }),
                };
            }).OrderBy(x => x.station).ThenBy(x => x.signal, StringComparer.Ordinal).ToList();

            return Ok(new
            {
                ok = true,
                now = Iso(now),
                last_tick_at = CbRunnerTask.LastTickAt is { } lt ? Iso(lt) : null,
                items = CbTestOverlay.Snapshot(now).Select(TestView),
                alarms = CbAlarmBoard.Active(now),
                signals,
            });
        }

        private CbApiResponse TestInject(string? body)
        {
            var b = ParseObject(body);
            var code = Str(b, "signal") ?? throw new ApiError(400, "signal_required", "signal (cb signal code) required");
            if (b["value"] is not JsonValue vv || !vv.TryGetValue<double>(out var value) || !double.IsFinite(value))
                throw new ApiError(400, "bad_value", "value must be a number");
            var ttl = b["ttl_min"] is JsonValue tv && tv.TryGetValue<double>(out var td) ? (int)td : 15;
            var s = _reg.Load();
            if (s.Signals.All(x => x.Code != code)) throw new ApiError(404, "not_found", $"signal '{code}' not found");
            var users = s.Params.Where(p => p.Enabled && WatchedSignals(s, p).Any(x => x.Code == code)).Select(p => p.Code).ToList();
            if (users.Count == 0) throw new ApiError(400, "not_watched", $"no enabled param watches '{code}' — the fake value would do nothing");
            var e = CbTestOverlay.Set(code, value, ttl, Str(b, "note"), DateTimeOffset.UtcNow);
            Console.WriteLine($"[CB-TEST] inject {code} = {value} until {e.ExpiresAt.ToOffset(TimeSpan.FromHours(7)):HH:mm:ss} {e.Note}");
            return Ok(new { ok = true, item = TestView(e), @params = users });
        }

        private static CbApiResponse TestClear(string? signal)
        {
            var removed = CbTestOverlay.Clear(signal);
            Console.WriteLine($"[CB-TEST] clear {signal ?? "all"} -> {removed}");
            return Ok(new { ok = true, removed });
        }

        /// <summary>Signals the runner feeds to the detector for a param (same choice as CbRunner): the pv signal, or the group members' pv_role signals.</summary>
        private static IEnumerable<CbSignalRow> WatchedSignals(CbRegistrySnapshot s, CbParamRow p)
        {
            if (p.GroupId is null)
                return s.Signals.Where(x => x.Id == p.PvSignalId);
            return s.GroupMembers.Where(m => m.GroupId == p.GroupId).OrderBy(m => m.Position, StringComparer.Ordinal)
                .SelectMany(m => s.Signals.Where(x => x.EquipmentId == m.EquipmentId && x.Role == p.PvRole).Take(1));
        }

        private CbApiResponse Monitor(string paramCode, int n)
        {
            var s = _reg.Load();
            var p = s.Params.SingleOrDefault(x => x.Code == paramCode) ?? throw new ApiError(404, "not_found", $"param '{paramCode}' not found");
            var det = s.Detectors.Single(d => d.Id == p.DetectorId);
            double? k = JsonNode.Parse(det.ParamsJson) is JsonObject dp && dp["k"] is JsonValue kv && kv.TryGetValue<double>(out var kd) ? kd : null;
            static double? F(double v) => double.IsFinite(v) ? v : null;
            var signals = _board.Of(paramCode, n).Select(x => new
            {
                signal = x.Signal,
                last = x.Samples.Count == 0 ? null : Sample(x.Samples[^1]),
                series = x.Samples.Select(Sample),
            });
            object Sample(DetectorSample d) => new
            {
                t = Iso(d.T), t_ms = d.T.ToUnixTimeMilliseconds(), value = d.Value, phase = d.Phase,
                center = F(d.Center), sigma = F(d.Sigma), eff_sigma = F(d.EffSigma), z = F(d.Z),
                lo = k is { } kk && double.IsFinite(d.Center) ? d.Center - kk * d.EffSigma : (double?)null,
                hi = k is { } kh && double.IsFinite(d.Center) ? d.Center + kh * d.EffSigma : (double?)null,
                outlier = d.Outlier, alarm = d.Alarm, suppressed = d.Suppressed,
            };
            var list = signals.ToList();
            return Ok(new { ok = true, param = p.Code, detector = det.Code, k, running = list.Count > 0, signals = list });
        }

        // ================================================================== helpers

        private sealed class ApiError : Exception
        {
            public int Status { get; }
            public string Code { get; }
            public ApiError(int status, string code, string message) : base(message) { Status = status; Code = code; }
        }

        private sealed class Q
        {
            private readonly IReadOnlyDictionary<string, string> _q;
            public Q(IReadOnlyDictionary<string, string> q) => _q = q;
            public string? Str(string k) => _q.TryGetValue(k, out var v) && !string.IsNullOrWhiteSpace(v) ? v.Trim() : null;
            public bool Bool(string k) => Str(k) is "1" or "true" or "TRUE" or "True" or "yes";
            public int Int(string k, int def, int min, int max)
            {
                if (Str(k) is not { } s) return def;
                if (!int.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v))
                    throw new ApiError(400, "bad_query", $"{k} must be an integer");
                return Math.Clamp(v, min, max);
            }
            /// <summary>unix ms, or ISO 8601 (no offset = server local time).</summary>
            public DateTimeOffset? Time(string k)
            {
                if (Str(k) is not { } s) return null;
                if (Regex.IsMatch(s, @"^\d{10,}$")) return DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(s, CultureInfo.InvariantCulture));
                if (DateTimeOffset.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.AssumeLocal, out var t)) return t;
                throw new ApiError(400, "bad_query", $"{k} must be unix ms or ISO 8601, got '{s}'");
            }
        }

        private sealed class Names
        {
            private readonly Dictionary<long, string> _p, _g, _s, _e, _r, _rs;
            public Names(CbRegistrySnapshot s)
            {
                _p = s.Params.ToDictionary(x => x.Id, x => x.Code);
                _g = s.Groups.ToDictionary(x => x.Id, x => x.Code);
                _s = s.Signals.ToDictionary(x => x.Id, x => x.Code);
                _e = s.Equipment.ToDictionary(x => x.Id, x => x.Code);
                _r = s.Rules.ToDictionary(x => x.Id, x => x.Code);
                _rs = s.Rulesets.ToDictionary(x => x.Id, x => x.Code);
            }
            private static string? N(Dictionary<long, string> m, long? id) => id is { } v ? (m.TryGetValue(v, out var c) ? c : null) : null;
            public string? Param(long? id) => N(_p, id);
            public string? Group(long? id) => N(_g, id);
            public string? Signal(long? id) => N(_s, id);
            public string? Equipment(long? id) => N(_e, id);
            public string? Rule(long? id) => N(_r, id);
            public string? Ruleset(long? id) => N(_rs, id);
        }

        private static string By(JsonObject b)
        {
            var by = Str(b, "by");
            if (string.IsNullOrWhiteSpace(by))
                throw new ApiError(400, "by_required", "body.by (the signed-in operator, filled in by BellBeast) is required");
            return by.Trim();
        }

        private static string? Str(JsonObject o, string k) => o[k] is JsonValue v && v.TryGetValue<string>(out var s) && !string.IsNullOrWhiteSpace(s) ? s : null;

        private static JsonObject ParseObject(string? body, bool allowEmpty = false)
        {
            if (string.IsNullOrWhiteSpace(body))
            {
                if (allowEmpty) return new JsonObject();
                throw new ApiError(400, "empty_body", "a JSON object body is required");
            }
            try
            {
                return JsonNode.Parse(body) as JsonObject ?? throw new ApiError(400, "bad_json", "body must be a JSON object");
            }
            catch (JsonException ex)
            {
                throw new ApiError(400, "bad_json", ex.Message);
            }
        }

        private static JsonObject? Find(JsonArray arr, string code)
            => arr.OfType<JsonObject>().FirstOrDefault(o => o["code"] is JsonValue v && v.TryGetValue<string>(out var c) && c == code);

        private static int IndexOf(JsonArray arr, string code)
        {
            for (var i = 0; i < arr.Count; i++)
                if (arr[i] is JsonObject o && o["code"] is JsonValue v && v.TryGetValue<string>(out var c) && c == code) return i;
            return -1;
        }

        /// <summary>ISO 8601 in the server's local offset (plant time on the plant machine).</summary>
        public static string Iso(DateTimeOffset t)
            => t.ToLocalTime().ToString("yyyy-MM-dd'T'HH:mm:ssK", CultureInfo.InvariantCulture);

        private static readonly IReadOnlyDictionary<string, string> NoHeaders = new Dictionary<string, string>();

        private static CbApiResponse Raw(int status, string body, IReadOnlyDictionary<string, string>? headers = null)
            => new(status, body, headers ?? NoHeaders);

        private static CbApiResponse Json(int status, object payload, IReadOnlyDictionary<string, string>? headers = null)
            => new(status, JsonSerializer.Serialize(payload, JsonOpts), headers ?? NoHeaders);

        private static CbApiResponse Ok(object payload, IReadOnlyDictionary<string, string>? headers = null) => Json(200, payload, headers);

        private static CbApiResponse Err(int status, string code, string message)
            => Json(status, new { ok = false, error = code, message });
    }
}
