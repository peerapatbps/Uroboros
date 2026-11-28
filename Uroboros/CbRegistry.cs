#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    // =====================================================================================
    // Connector box — config registry (design 07 §4).
    // Source of truth = cb_* tables in the existing Uroboros SQLite DB (data.db).
    // cb_config.json = whole-registry seed/export; rows reference each other by `code`,
    // which is mapped to integer FKs on import. Nothing here knows any tag / setpoint /
    // rule / severity / message: those only exist as data.
    // =====================================================================================

    // ------------------------------------------------------------------ DB rows (with ids)

    public sealed record CbSlotTypeRow(long Id, string Code, string Kind, string SchemaFile, string? Description);
    public sealed record CbSourceRow(long Id, string Code, long SlotTypeId, string ParamsJson, string? Description);
    public sealed record CbEquipmentRow(long Id, string Code, string Name, string? Station, string Kind, string? Description);
    public sealed record CbSignalRow(long Id, string Code, long? EquipmentId, long SourceId, string Role, string? Tag,
                                     string? Unit, double Scale, string? Description);
    public sealed record CbGroupRow(long Id, string Code, string Kind, string Aggregate, double? ActiveOn,
                                    int SwapWindowSec, string? Description);
    public sealed record CbGroupMemberRow(long Id, long GroupId, long EquipmentId, string Position);
    public sealed record CbDetectorRow(long Id, string Code, long SlotTypeId, string ParamsJson, string? Description);
    public sealed record CbRulesetRow(long Id, string Code, int Version, string? Description);
    public sealed record CbRuleRow(long Id, long RulesetId, int Ord, string Code, string WhenJson, string ThenJson,
                                   bool Enabled, string? Description);
    public sealed record CbSinkRow(long Id, string Code, long SlotTypeId, string ParamsJson, string? Description);
    public sealed record CbParamRow(long Id, string Code, string Scope, long? PvSignalId, string? PvRole, long? SpSignalId,
                                    long? EquipmentId, long? GroupId, long DetectorId, long? RulesetId,
                                    long? ToleranceSourceId, long SinkId, string? SeverityJson, string? SettleJson,
                                    int MergeSec, bool Enabled, string? Description, string? DefaultThenJson = null);

    public sealed class CbRegistrySnapshot
    {
        public List<CbSlotTypeRow> SlotTypes { get; } = new();
        public List<CbSourceRow> Sources { get; } = new();
        public List<CbEquipmentRow> Equipment { get; } = new();
        public List<CbSignalRow> Signals { get; } = new();
        public List<CbGroupRow> Groups { get; } = new();
        public List<CbGroupMemberRow> GroupMembers { get; } = new();
        public List<CbDetectorRow> Detectors { get; } = new();
        public List<CbRulesetRow> Rulesets { get; } = new();
        public List<CbRuleRow> Rules { get; } = new();
        public List<CbSinkRow> Sinks { get; } = new();
        public List<CbParamRow> Params { get; } = new();
    }

    // ------------------------------------------------------------------ cb_config.json DTOs (by code)

    public sealed class CbConfigDoc
    {
        public int FormatVersion { get; set; } = 1;
        public List<CbSlotTypeDto> SlotTypes { get; set; } = new();
        public List<CbSourceDto> Sources { get; set; } = new();
        public List<CbEquipmentDto> Equipment { get; set; } = new();
        public List<CbSignalDto> Signals { get; set; } = new();
        public List<CbGroupDto> Groups { get; set; } = new();
        public List<CbDetectorDto> Detectors { get; set; } = new();
        public List<CbRulesetDto> Rulesets { get; set; } = new();
        public List<CbSinkDto> Sinks { get; set; } = new();
        public List<CbParamDto> Params { get; set; } = new();
    }

    public sealed class CbSlotTypeDto
    {
        public string Code { get; set; } = "";
        public string Kind { get; set; } = "";
        public string SchemaFile { get; set; } = "";
        public string? Description { get; set; }
    }

    /// <summary>Shape shared by cb_source / cb_detector / cb_sink: a configured slot instance.</summary>
    public class CbSlotDto
    {
        public string Code { get; set; } = "";
        public string SlotType { get; set; } = "";
        public JsonNode? Params { get; set; }
        public string? Description { get; set; }
    }
    public sealed class CbSourceDto : CbSlotDto { }
    public sealed class CbDetectorDto : CbSlotDto { }
    public sealed class CbSinkDto : CbSlotDto { }

    public sealed class CbEquipmentDto
    {
        public string Code { get; set; } = "";
        public string Name { get; set; } = "";
        public string? Station { get; set; }
        public string Kind { get; set; } = "";
        public string? Description { get; set; }
    }

    public sealed class CbSignalDto
    {
        public string Code { get; set; } = "";
        public string? Equipment { get; set; }
        public string Source { get; set; } = "";
        public string Role { get; set; } = "";
        public string? Tag { get; set; }
        public string? Unit { get; set; }
        public double Scale { get; set; } = 1;
        public string? Description { get; set; }
    }

    public sealed class CbGroupDto
    {
        public string Code { get; set; } = "";
        public string Kind { get; set; } = "";
        public string Aggregate { get; set; } = "";
        public double? ActiveOn { get; set; }
        public int SwapWindowSec { get; set; }
        public string? Description { get; set; }
        public List<CbGroupMemberDto> Members { get; set; } = new();
    }

    public sealed class CbGroupMemberDto
    {
        public string Position { get; set; } = "";
        public string Equipment { get; set; } = "";
    }

    public sealed class CbRulesetDto
    {
        public string Code { get; set; } = "";
        public int Version { get; set; }
        public string? Description { get; set; }
        public List<CbRuleDto> Rules { get; set; } = new();
    }

    public sealed class CbRuleDto
    {
        public int Ord { get; set; }
        public string Code { get; set; } = "";
        public JsonNode? When { get; set; }
        public JsonNode? Then { get; set; }
        public bool Enabled { get; set; } = true;
        public string? Description { get; set; }
    }

    public sealed class CbParamDto
    {
        public string Code { get; set; } = "";
        public string Scope { get; set; } = "";
        public string? PvSignal { get; set; }
        public string? PvRole { get; set; }
        public string? SpSignal { get; set; }
        public string? Equipment { get; set; }
        public string? Group { get; set; }
        public string Detector { get; set; } = "";
        public string? Ruleset { get; set; }
        public JsonNode? DefaultThen { get; set; }
        public string? ToleranceSource { get; set; }
        public string Sink { get; set; } = "";
        public JsonNode? Severity { get; set; }
        public JsonNode? Settle { get; set; }
        public int MergeSec { get; set; }
        public bool Enabled { get; set; } = true;
        public string? Description { get; set; }
    }

    public sealed record CbTableCount(int Added, int Kept, int Removed);

    public sealed class CbImportResult
    {
        public bool Ok { get; init; }
        public bool DryRun { get; init; }
        public List<CbError> Errors { get; init; } = new();
        /// <summary>Per table: rows added / kept-or-updated (same code) / removed (code no longer in file).</summary>
        public Dictionary<string, CbTableCount> Counts { get; init; } = new(StringComparer.Ordinal);
    }

    // ------------------------------------------------------------------ store

    public sealed class CbRegistryStore
    {
        public const string ConfigSchemaFile = "cb_config.schema.json";
        public const string SlotSchemaDir = "cb_schema";

        public static readonly JsonSerializerOptions JsonOpts = new()
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
            WriteIndented = true,
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping, // keep Thai names readable in the file
            NumberHandling = JsonNumberHandling.Strict,
        };

        private static readonly JsonSerializerOptions CompactOpts = new()
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        private readonly string _dbPath;
        private readonly string _configDir;

        /// <param name="dbPath">Uroboros SQLite DB (production: MetricsDb.DbPath = data.db).</param>
        /// <param name="configDir">Folder holding cb_config.schema.json and cb_schema/*.schema.json.</param>
        public CbRegistryStore(string dbPath, string configDir)
        {
            _dbPath = dbPath;
            _configDir = configDir;
        }

        public static string DefaultConfigDir => Path.Combine(AppContext.BaseDirectory, "config");

        public string ConfigDir => _configDir;

        private SqliteConnection Open()
        {
            var dir = Path.GetDirectoryName(Path.GetFullPath(_dbPath));
            if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);
            var c = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = _dbPath,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Pooling = false,
                ForeignKeys = true,
            }.ToString());
            c.Open();
            Exec(c, "PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 3000;");
            return c;
        }

        // -------------------------------------------------------------- DDL

        internal const string Ddl = @"
CREATE TABLE IF NOT EXISTS cb_slot_type (
  id          INTEGER PRIMARY KEY,
  code        TEXT NOT NULL UNIQUE,
  kind        TEXT NOT NULL CHECK (kind IN ('value','tolerance','detector','sink')),
  schema_file TEXT NOT NULL,
  description TEXT
);
CREATE TABLE IF NOT EXISTS cb_source (
  id           INTEGER PRIMARY KEY,
  code         TEXT NOT NULL UNIQUE,
  slot_type_id INTEGER NOT NULL REFERENCES cb_slot_type(id),
  params_json  TEXT NOT NULL,
  description  TEXT
);
CREATE TABLE IF NOT EXISTS cb_equipment (
  id          INTEGER PRIMARY KEY,
  code        TEXT NOT NULL UNIQUE,
  name        TEXT NOT NULL,
  station     TEXT,
  kind        TEXT NOT NULL,
  description TEXT
);
CREATE TABLE IF NOT EXISTS cb_signal (
  id           INTEGER PRIMARY KEY,
  code         TEXT NOT NULL UNIQUE,
  equipment_id INTEGER REFERENCES cb_equipment(id),
  source_id    INTEGER NOT NULL REFERENCES cb_source(id),
  role         TEXT NOT NULL,
  tag          TEXT,
  unit         TEXT,
  scale        REAL NOT NULL DEFAULT 1,
  description  TEXT
);
CREATE TABLE IF NOT EXISTS cb_group (
  id              INTEGER PRIMARY KEY,
  code            TEXT NOT NULL UNIQUE,
  kind            TEXT NOT NULL,
  aggregate       TEXT NOT NULL,
  active_on       REAL,
  swap_window_sec INTEGER NOT NULL DEFAULT 0,
  description     TEXT
);
CREATE TABLE IF NOT EXISTS cb_group_member (
  id           INTEGER PRIMARY KEY,
  group_id     INTEGER NOT NULL REFERENCES cb_group(id) ON DELETE CASCADE,
  equipment_id INTEGER NOT NULL REFERENCES cb_equipment(id),
  position     TEXT NOT NULL,
  UNIQUE (group_id, position),
  UNIQUE (group_id, equipment_id)
);
CREATE TABLE IF NOT EXISTS cb_detector (
  id           INTEGER PRIMARY KEY,
  code         TEXT NOT NULL UNIQUE,
  slot_type_id INTEGER NOT NULL REFERENCES cb_slot_type(id),
  params_json  TEXT NOT NULL,
  description  TEXT
);
CREATE TABLE IF NOT EXISTS cb_ruleset (
  id          INTEGER PRIMARY KEY,
  code        TEXT NOT NULL UNIQUE,
  version     INTEGER NOT NULL,
  description TEXT
);
CREATE TABLE IF NOT EXISTS cb_rule (
  id          INTEGER PRIMARY KEY,
  ruleset_id  INTEGER NOT NULL REFERENCES cb_ruleset(id) ON DELETE CASCADE,
  ord         INTEGER NOT NULL,
  code        TEXT NOT NULL,
  when_json   TEXT NOT NULL,
  then_json   TEXT NOT NULL,
  enabled     INTEGER NOT NULL DEFAULT 1,
  description TEXT,
  UNIQUE (ruleset_id, code),
  UNIQUE (ruleset_id, ord)
);
CREATE TABLE IF NOT EXISTS cb_sink (
  id           INTEGER PRIMARY KEY,
  code         TEXT NOT NULL UNIQUE,
  slot_type_id INTEGER NOT NULL REFERENCES cb_slot_type(id),
  params_json  TEXT NOT NULL,
  description  TEXT
);
CREATE TABLE IF NOT EXISTS cb_param (
  id                  INTEGER PRIMARY KEY,
  code                TEXT NOT NULL UNIQUE,
  scope               TEXT NOT NULL CHECK (scope IN ('equipment','group')),
  pv_signal_id        INTEGER REFERENCES cb_signal(id),
  pv_role             TEXT,
  sp_signal_id        INTEGER REFERENCES cb_signal(id),
  equipment_id        INTEGER REFERENCES cb_equipment(id),
  group_id            INTEGER REFERENCES cb_group(id),
  detector_id         INTEGER NOT NULL REFERENCES cb_detector(id),
  ruleset_id          INTEGER REFERENCES cb_ruleset(id),
  tolerance_source_id INTEGER REFERENCES cb_source(id),
  sink_id             INTEGER NOT NULL REFERENCES cb_sink(id),
  severity_json       TEXT,
  settle_json         TEXT,
  merge_sec           INTEGER NOT NULL DEFAULT 0,
  enabled             INTEGER NOT NULL DEFAULT 1,
  description         TEXT,
  default_then_json   TEXT,
  CHECK ((scope = 'equipment' AND equipment_id IS NOT NULL AND group_id IS NULL AND pv_signal_id IS NOT NULL)
      OR (scope = 'group'     AND group_id IS NOT NULL AND equipment_id IS NULL AND pv_role IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS ix_cb_signal_source    ON cb_signal(source_id);
CREATE INDEX IF NOT EXISTS ix_cb_signal_equipment ON cb_signal(equipment_id);
CREATE INDEX IF NOT EXISTS ix_cb_member_equipment ON cb_group_member(equipment_id);
CREATE INDEX IF NOT EXISTS ix_cb_rule_ruleset     ON cb_rule(ruleset_id, ord);
";

        public void EnsureSchema()
        {
            using var c = Open();
            Exec(c, Ddl);
            if (Migrate(c)) Exec(c, Ddl); // indexes go with a rebuilt table
        }

        /// <summary>
        /// Brings an older cb_* schema up to <see cref="Ddl"/> where CREATE IF NOT EXISTS cannot:
        /// cb_param.ruleset_id became nullable (ruleset optional) and gained default_then_json.
        /// True when a table was rebuilt (caller re-runs the DDL for its indexes).
        /// </summary>
        internal static bool Migrate(SqliteConnection c)
            => CbSchemaMigration.RebuildIfNeeded(c, Ddl, "cb_param",
                cols => cols.TryGetValue("ruleset_id", out var nn) && nn || !cols.ContainsKey("default_then_json"));

        // -------------------------------------------------------------- read

        public CbRegistrySnapshot Load()
        {
            EnsureSchema();
            using var c = Open();
            return Load(c, null);
        }

        private static CbRegistrySnapshot Load(SqliteConnection c, SqliteTransaction? tx)
        {
            var s = new CbRegistrySnapshot();
            Read(c, tx, "SELECT id, code, kind, schema_file, description FROM cb_slot_type ORDER BY id",
                r => s.SlotTypes.Add(new(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), Str(r, 4))));
            Read(c, tx, "SELECT id, code, slot_type_id, params_json, description FROM cb_source ORDER BY id",
                r => s.Sources.Add(new(r.GetInt64(0), r.GetString(1), r.GetInt64(2), r.GetString(3), Str(r, 4))));
            Read(c, tx, "SELECT id, code, name, station, kind, description FROM cb_equipment ORDER BY id",
                r => s.Equipment.Add(new(r.GetInt64(0), r.GetString(1), r.GetString(2), Str(r, 3), r.GetString(4), Str(r, 5))));
            Read(c, tx, "SELECT id, code, equipment_id, source_id, role, tag, unit, scale, description FROM cb_signal ORDER BY id",
                r => s.Signals.Add(new(r.GetInt64(0), r.GetString(1), Lng(r, 2), r.GetInt64(3), r.GetString(4), Str(r, 5),
                                       Str(r, 6), r.GetDouble(7), Str(r, 8))));
            Read(c, tx, "SELECT id, code, kind, aggregate, active_on, swap_window_sec, description FROM cb_group ORDER BY id",
                r => s.Groups.Add(new(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3),
                                      r.IsDBNull(4) ? null : r.GetDouble(4), r.GetInt32(5), Str(r, 6))));
            Read(c, tx, "SELECT id, group_id, equipment_id, position FROM cb_group_member ORDER BY group_id, id",
                r => s.GroupMembers.Add(new(r.GetInt64(0), r.GetInt64(1), r.GetInt64(2), r.GetString(3))));
            Read(c, tx, "SELECT id, code, slot_type_id, params_json, description FROM cb_detector ORDER BY id",
                r => s.Detectors.Add(new(r.GetInt64(0), r.GetString(1), r.GetInt64(2), r.GetString(3), Str(r, 4))));
            Read(c, tx, "SELECT id, code, version, description FROM cb_ruleset ORDER BY id",
                r => s.Rulesets.Add(new(r.GetInt64(0), r.GetString(1), r.GetInt32(2), Str(r, 3))));
            Read(c, tx, "SELECT id, ruleset_id, ord, code, when_json, then_json, enabled, description FROM cb_rule ORDER BY ruleset_id, ord",
                r => s.Rules.Add(new(r.GetInt64(0), r.GetInt64(1), r.GetInt32(2), r.GetString(3), r.GetString(4),
                                     r.GetString(5), r.GetInt64(6) != 0, Str(r, 7))));
            Read(c, tx, "SELECT id, code, slot_type_id, params_json, description FROM cb_sink ORDER BY id",
                r => s.Sinks.Add(new(r.GetInt64(0), r.GetString(1), r.GetInt64(2), r.GetString(3), Str(r, 4))));
            Read(c, tx, @"SELECT id, code, scope, pv_signal_id, pv_role, sp_signal_id, equipment_id, group_id, detector_id,
                                 ruleset_id, tolerance_source_id, sink_id, severity_json, settle_json, merge_sec, enabled, description,
                                 default_then_json
                          FROM cb_param ORDER BY id",
                r => s.Params.Add(new(r.GetInt64(0), r.GetString(1), r.GetString(2), Lng(r, 3), Str(r, 4), Lng(r, 5),
                                      Lng(r, 6), Lng(r, 7), r.GetInt64(8), Lng(r, 9), Lng(r, 10), r.GetInt64(11),
                                      Str(r, 12), Str(r, 13), r.GetInt32(14), r.GetInt64(15) != 0, Str(r, 16), Str(r, 17))));
            return s;
        }

        // -------------------------------------------------------------- export

        public CbConfigDoc Export() => ToDoc(Load());

        public string ExportJson() => JsonSerializer.Serialize(Export(), JsonOpts);

        public static CbConfigDoc ToDoc(CbRegistrySnapshot s)
        {
            var slot = s.SlotTypes.ToDictionary(x => x.Id, x => x.Code);
            var src = s.Sources.ToDictionary(x => x.Id, x => x.Code);
            var eq = s.Equipment.ToDictionary(x => x.Id, x => x.Code);
            var sig = s.Signals.ToDictionary(x => x.Id, x => x.Code);
            var grp = s.Groups.ToDictionary(x => x.Id, x => x.Code);
            var det = s.Detectors.ToDictionary(x => x.Id, x => x.Code);
            var rs = s.Rulesets.ToDictionary(x => x.Id, x => x.Code);
            var snk = s.Sinks.ToDictionary(x => x.Id, x => x.Code);
            string? Opt(Dictionary<long, string> m, long? id) => id is { } v ? m[v] : null;

            return new CbConfigDoc
            {
                SlotTypes = s.SlotTypes.Select(x => new CbSlotTypeDto
                { Code = x.Code, Kind = x.Kind, SchemaFile = x.SchemaFile, Description = x.Description }).ToList(),
                Sources = s.Sources.Select(x => new CbSourceDto
                { Code = x.Code, SlotType = slot[x.SlotTypeId], Params = Node(x.ParamsJson), Description = x.Description }).ToList(),
                Equipment = s.Equipment.Select(x => new CbEquipmentDto
                { Code = x.Code, Name = x.Name, Station = x.Station, Kind = x.Kind, Description = x.Description }).ToList(),
                Signals = s.Signals.Select(x => new CbSignalDto
                {
                    Code = x.Code, Equipment = Opt(eq, x.EquipmentId), Source = src[x.SourceId], Role = x.Role,
                    Tag = x.Tag, Unit = x.Unit, Scale = x.Scale, Description = x.Description
                }).ToList(),
                Groups = s.Groups.Select(g => new CbGroupDto
                {
                    Code = g.Code, Kind = g.Kind, Aggregate = g.Aggregate, ActiveOn = g.ActiveOn,
                    SwapWindowSec = g.SwapWindowSec, Description = g.Description,
                    Members = s.GroupMembers.Where(m => m.GroupId == g.Id)
                        .Select(m => new CbGroupMemberDto { Position = m.Position, Equipment = eq[m.EquipmentId] }).ToList()
                }).ToList(),
                Detectors = s.Detectors.Select(x => new CbDetectorDto
                { Code = x.Code, SlotType = slot[x.SlotTypeId], Params = Node(x.ParamsJson), Description = x.Description }).ToList(),
                Rulesets = s.Rulesets.Select(r => new CbRulesetDto
                {
                    Code = r.Code, Version = r.Version, Description = r.Description,
                    Rules = s.Rules.Where(u => u.RulesetId == r.Id).OrderBy(u => u.Ord).Select(u => new CbRuleDto
                    {
                        Ord = u.Ord, Code = u.Code, When = Node(u.WhenJson), Then = Node(u.ThenJson),
                        Enabled = u.Enabled, Description = u.Description
                    }).ToList()
                }).ToList(),
                Sinks = s.Sinks.Select(x => new CbSinkDto
                { Code = x.Code, SlotType = slot[x.SlotTypeId], Params = Node(x.ParamsJson), Description = x.Description }).ToList(),
                Params = s.Params.Select(p => new CbParamDto
                {
                    Code = p.Code, Scope = p.Scope, PvSignal = Opt(sig, p.PvSignalId), PvRole = p.PvRole,
                    SpSignal = Opt(sig, p.SpSignalId), Equipment = Opt(eq, p.EquipmentId), Group = Opt(grp, p.GroupId),
                    Detector = det[p.DetectorId], Ruleset = Opt(rs, p.RulesetId), DefaultThen = NodeOpt(p.DefaultThenJson), ToleranceSource = Opt(src, p.ToleranceSourceId),
                    Sink = snk[p.SinkId], Severity = NodeOpt(p.SeverityJson), Settle = NodeOpt(p.SettleJson),
                    MergeSec = p.MergeSec, Enabled = p.Enabled, Description = p.Description
                }).ToList(),
            };
        }

        // -------------------------------------------------------------- import

        /// <summary>
        /// Validate (JSON Schema of the file + params_json per slot type + FK/consistency) and, if clean,
        /// replace the whole registry in ONE transaction. Rows are upserted by code so ids stay stable for
        /// rows that keep their code; codes missing from the file are deleted. Any failure → rollback.
        /// dryRun: identical path (incl. DB constraint + foreign_key_check) but always rolled back.
        /// </summary>
        public CbImportResult Import(string json, bool dryRun)
        {
            var errors = new List<CbError>();
            CbConfigDoc? doc = Validate(json, errors);
            if (doc is null || errors.Count > 0)
                return new CbImportResult { Ok = false, DryRun = dryRun, Errors = errors };

            EnsureSchema();
            using var c = Open();
            using var tx = c.BeginTransaction();
            try
            {
                var counts = Write(c, tx, doc);

                var fk = ForeignKeyCheck(c, tx);
                if (fk.Count > 0)
                {
                    tx.Rollback();
                    return new CbImportResult { Ok = false, DryRun = dryRun, Errors = fk };
                }

                if (dryRun) tx.Rollback(); else tx.Commit();
                return new CbImportResult { Ok = true, DryRun = dryRun, Counts = counts };
            }
            catch (CbImportBlockedException ex)
            {
                tx.Rollback();
                return new CbImportResult { Ok = false, DryRun = dryRun, Errors = ex.Errors };
            }
            catch (SqliteException ex)
            {
                try { tx.Rollback(); } catch { /* already rolled back */ }
                return new CbImportResult
                {
                    Ok = false, DryRun = dryRun,
                    Errors = new() { new CbError("$", "database rejected import: " + ex.Message) }
                };
            }
        }

        /// <summary>Validation only, no DB access. Returns the parsed doc when the JSON is at least well-formed.</summary>
        public CbConfigDoc? Validate(string json, List<CbError> errors)
        {
            JsonDocument parsed;
            try { parsed = JsonDocument.Parse(json); }
            catch (JsonException ex)
            {
                errors.Add(new CbError("$", $"invalid JSON (line {(ex.LineNumber ?? 0) + 1}): {ex.Message}"));
                return null;
            }

            using (parsed)
            {
                var top = LoadSchema(Path.Combine(_configDir, ConfigSchemaFile), "$", errors);
                if (top is null) return null;
                errors.AddRange(top.Validate(parsed.RootElement));
                if (errors.Count > 0) return null;

                CbConfigDoc? doc;
                try { doc = parsed.RootElement.Deserialize<CbConfigDoc>(JsonOpts); }
                catch (JsonException ex)
                {
                    errors.Add(new CbError(ex.Path ?? "$", ex.Message));
                    return null;
                }
                if (doc is null) { errors.Add(new CbError("$", "empty document")); return null; }

                new CbSemanticCheck(doc, this, errors).Run();
                return doc;
            }
        }

        private readonly Dictionary<string, CbJsonSchema> _schemaCache = new(StringComparer.OrdinalIgnoreCase);

        internal CbJsonSchema? LoadSchema(string fullPath, string errPath, List<CbError> errors)
        {
            lock (_schemaCache)
            {
                if (_schemaCache.TryGetValue(fullPath, out var cached)) return cached;
                if (!File.Exists(fullPath))
                {
                    errors.Add(new CbError(errPath, $"schema file not found: {fullPath}"));
                    return null;
                }
                try
                {
                    var s = CbJsonSchema.Load(fullPath);
                    _schemaCache[fullPath] = s;
                    return s;
                }
                catch (Exception ex) when (ex is FormatException or JsonException or IOException)
                {
                    errors.Add(new CbError(errPath, ex.Message));
                    return null;
                }
            }
        }

        /// <summary>Resolve a slot type's schema_file inside cb_schema/ (no path escape).</summary>
        internal string? ResolveSlotSchema(string schemaFile)
        {
            var baseDir = Path.GetFullPath(Path.Combine(_configDir, SlotSchemaDir));
            var full = Path.GetFullPath(Path.Combine(baseDir, schemaFile));
            return full.StartsWith(baseDir + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase) ? full : null;
        }

        private static Dictionary<string, CbTableCount> Write(SqliteConnection c, SqliteTransaction tx, CbConfigDoc d)
        {
            var counts = new Dictionary<string, CbTableCount>(StringComparer.Ordinal);

            // rows the runtime log (ev_*) still points at cannot be removed: report them all before touching anything
            var blocked = RemovalsStillReferenced(c, tx, d);
            if (blocked.Count > 0) throw new CbImportBlockedException(blocked);

            // parents → children (upsert by code, ids kept for existing codes)
            var slot = Upsert(c, tx, counts, "cb_slot_type", new[] { "kind", "schema_file", "description" },
                d.SlotTypes.Select(x => (x.Code, new object?[] { x.Kind, x.SchemaFile, x.Description })));
            var src = Upsert(c, tx, counts, "cb_source", new[] { "slot_type_id", "params_json", "description" },
                d.Sources.Select(x => (x.Code, new object?[] { slot[x.SlotType], Compact(x.Params), x.Description })));
            var eq = Upsert(c, tx, counts, "cb_equipment", new[] { "name", "station", "kind", "description" },
                d.Equipment.Select(x => (x.Code, new object?[] { x.Name, x.Station, x.Kind, x.Description })));
            var sig = Upsert(c, tx, counts, "cb_signal",
                new[] { "equipment_id", "source_id", "role", "tag", "unit", "scale", "description" },
                d.Signals.Select(x => (x.Code, new object?[]
                { x.Equipment is null ? null : eq[x.Equipment], src[x.Source], x.Role, x.Tag, x.Unit, x.Scale, x.Description })));
            var grp = Upsert(c, tx, counts, "cb_group", new[] { "kind", "aggregate", "active_on", "swap_window_sec", "description" },
                d.Groups.Select(x => (x.Code, new object?[] { x.Kind, x.Aggregate, x.ActiveOn, x.SwapWindowSec, x.Description })));
            var det = Upsert(c, tx, counts, "cb_detector", new[] { "slot_type_id", "params_json", "description" },
                d.Detectors.Select(x => (x.Code, new object?[] { slot[x.SlotType], Compact(x.Params), x.Description })));
            var rs = Upsert(c, tx, counts, "cb_ruleset", new[] { "version", "description" },
                d.Rulesets.Select(x => (x.Code, new object?[] { x.Version, x.Description })));
            var snk = Upsert(c, tx, counts, "cb_sink", new[] { "slot_type_id", "params_json", "description" },
                d.Sinks.Select(x => (x.Code, new object?[] { slot[x.SlotType], Compact(x.Params), x.Description })));
            var prm = Upsert(c, tx, counts, "cb_param",
                new[] { "scope", "pv_signal_id", "pv_role", "sp_signal_id", "equipment_id", "group_id", "detector_id",
                        "ruleset_id", "tolerance_source_id", "sink_id", "severity_json", "settle_json", "merge_sec",
                        "enabled", "description", "default_then_json" },
                d.Params.Select(p => (p.Code, new object?[]
                {
                    p.Scope, p.PvSignal is null ? null : sig[p.PvSignal], p.PvRole,
                    p.SpSignal is null ? null : sig[p.SpSignal], p.Equipment is null ? null : eq[p.Equipment],
                    p.Group is null ? null : grp[p.Group], det[p.Detector], p.Ruleset is null ? null : rs[p.Ruleset],
                    p.ToleranceSource is null ? null : src[p.ToleranceSource], snk[p.Sink],
                    CompactOpt(p.Severity), CompactOpt(p.Settle), p.MergeSec, p.Enabled ? 1 : 0, p.Description,
                    CompactOpt(p.DefaultThen)
                })));

            // group members: no one references them → replace per group
            var memberAdded = 0;
            var memberBefore = Scalar(c, tx, "SELECT COUNT(*) FROM cb_group_member");
            Exec(c, tx, "DELETE FROM cb_group_member");
            foreach (var g in d.Groups)
                foreach (var m in g.Members)
                {
                    Exec(c, tx, "INSERT INTO cb_group_member(group_id, equipment_id, position) VALUES ($g, $e, $p)",
                        ("$g", grp[g.Code]), ("$e", eq[m.Equipment]), ("$p", m.Position));
                    memberAdded++;
                }
            counts["cb_group_member"] = new CbTableCount(memberAdded, 0, (int)memberBefore);

            // rules: upsert by (ruleset, code), keep ids; move ords out of the way first so re-ordering
            // does not trip UNIQUE(ruleset_id, ord) mid-way.
            int rAdd = 0, rKeep = 0, rDel = 0;
            Exec(c, tx, "UPDATE cb_rule SET ord = -ord - 1000000");
            foreach (var r in d.Rulesets)
            {
                var rsId = rs[r.Code];
                var existing = new Dictionary<string, long>(StringComparer.Ordinal);
                Read(c, tx, "SELECT code, id FROM cb_rule WHERE ruleset_id = $r",
                    rd => existing[rd.GetString(0)] = rd.GetInt64(1), ("$r", rsId));
                var keep = r.Rules.Select(x => x.Code).ToHashSet(StringComparer.Ordinal);
                foreach (var gone in existing.Where(kv => !keep.Contains(kv.Key)))
                {
                    Exec(c, tx, "DELETE FROM cb_rule WHERE id = $id", ("$id", gone.Value));
                    rDel++;
                }
                foreach (var u in r.Rules)
                {
                    if (existing.ContainsKey(u.Code)) rKeep++; else rAdd++;
                    Exec(c, tx, @"INSERT INTO cb_rule(ruleset_id, ord, code, when_json, then_json, enabled, description)
                                  VALUES ($r, $o, $c, $w, $t, $e, $d)
                                  ON CONFLICT(ruleset_id, code) DO UPDATE SET ord = excluded.ord, when_json = excluded.when_json,
                                    then_json = excluded.then_json, enabled = excluded.enabled, description = excluded.description",
                        ("$r", rsId), ("$o", u.Ord), ("$c", u.Code), ("$w", Compact(u.When)), ("$t", Compact(u.Then)),
                        ("$e", u.Enabled ? 1 : 0), ("$d", u.Description));
                }
            }
            // rules of rulesets that are about to be removed
            rDel += (int)Scalar(c, tx, "SELECT COUNT(*) FROM cb_rule WHERE ord < -999999");
            Exec(c, tx, "DELETE FROM cb_rule WHERE ord < -999999");
            counts["cb_rule"] = new CbTableCount(rAdd, rKeep, rDel);

            // children → parents: drop codes no longer present
            Prune(c, tx, counts, "cb_param", prm);
            Prune(c, tx, counts, "cb_signal", sig);
            Prune(c, tx, counts, "cb_detector", det);
            Prune(c, tx, counts, "cb_sink", snk);
            Prune(c, tx, counts, "cb_source", src);
            Prune(c, tx, counts, "cb_group", grp);
            Prune(c, tx, counts, "cb_ruleset", rs);
            Prune(c, tx, counts, "cb_equipment", eq);
            Prune(c, tx, counts, "cb_slot_type", slot);
            return counts;
        }

        private sealed class CbImportBlockedException : Exception
        {
            public List<CbError> Errors { get; }
            public CbImportBlockedException(List<CbError> errors) : base("import blocked") => Errors = errors;
        }

        /// <summary>
        /// For every registry row whose code is missing from the file: is it referenced by a runtime (ev_*) table?
        /// Referencing columns are discovered from PRAGMA foreign_key_list, so new ev_* tables are covered automatically.
        /// </summary>
        private static List<CbError> RemovalsStillReferenced(SqliteConnection c, SqliteTransaction tx, CbConfigDoc d)
        {
            var errs = new List<CbError>();
            var refs = new List<(string Table, string From, string To)>();
            var evTables = new List<string>();
            Read(c, tx, "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'ev\\_%' ESCAPE '\\'",
                r => evTables.Add(r.GetString(0)));
            if (evTables.Count == 0) return errs;
            foreach (var t in evTables)
                Read(c, tx, $"PRAGMA foreign_key_list({t})", r => refs.Add((t, r.GetString(3), r.GetString(2))));

            void Check(string table, string path, string what, IEnumerable<(long Id, string Label)> gone)
            {
                var targets = refs.Where(x => string.Equals(x.To, table, StringComparison.OrdinalIgnoreCase)).ToList();
                if (targets.Count == 0) return;
                foreach (var (id, label) in gone)
                {
                    var uses = new List<string>();
                    foreach (var (rt, from, _) in targets)
                    {
                        var n = Scalar(c, tx, $"SELECT COUNT(*) FROM {rt} WHERE {from} = {id.ToString(CultureInfo.InvariantCulture)}");
                        if (n > 0) uses.Add($"{n.ToString(CultureInfo.InvariantCulture)} × {rt}.{from}");
                    }
                    if (uses.Count > 0)
                        errs.Add(new CbError(path, $"{what} '{label}' is missing from the file but the runtime log still references it " +
                                                   $"({string.Join(", ", uses)}); keep it (e.g. enabled=false) instead of removing"));
                }
            }

            IEnumerable<(long, string)> Gone(string table, IEnumerable<string> keep)
            {
                var k = keep.ToHashSet(StringComparer.Ordinal);
                var list = new List<(long, string)>();
                Read(c, tx, $"SELECT id, code FROM {table}", r => { if (!k.Contains(r.GetString(1))) list.Add((r.GetInt64(0), r.GetString(1))); });
                return list;
            }

            Check("cb_param", "$.params", "param", Gone("cb_param", d.Params.Select(x => x.Code)));
            Check("cb_signal", "$.signals", "signal", Gone("cb_signal", d.Signals.Select(x => x.Code)));
            Check("cb_equipment", "$.equipment", "equipment", Gone("cb_equipment", d.Equipment.Select(x => x.Code)));
            Check("cb_group", "$.groups", "group", Gone("cb_group", d.Groups.Select(x => x.Code)));
            Check("cb_detector", "$.detectors", "detector", Gone("cb_detector", d.Detectors.Select(x => x.Code)));
            Check("cb_ruleset", "$.rulesets", "ruleset", Gone("cb_ruleset", d.Rulesets.Select(x => x.Code)));
            Check("cb_sink", "$.sinks", "sink", Gone("cb_sink", d.Sinks.Select(x => x.Code)));
            Check("cb_source", "$.sources", "source", Gone("cb_source", d.Sources.Select(x => x.Code)));

            // rules are keyed by (ruleset, code)
            var keepRules = d.Rulesets.SelectMany(r => r.Rules.Select(u => r.Code + "/" + u.Code)).ToHashSet(StringComparer.Ordinal);
            var goneRules = new List<(long, string)>();
            Read(c, tx, "SELECT u.id, s.code || '/' || u.code FROM cb_rule u JOIN cb_ruleset s ON s.id = u.ruleset_id",
                r => { if (!keepRules.Contains(r.GetString(1))) goneRules.Add((r.GetInt64(0), r.GetString(1))); });
            Check("cb_rule", "$.rulesets", "rule", goneRules);
            return errs;
        }

        private static Dictionary<string, long> Upsert(SqliteConnection c, SqliteTransaction tx,
            Dictionary<string, CbTableCount> counts, string table, string[] cols,
            IEnumerable<(string Code, object?[] Values)> rows)
        {
            var before = new HashSet<string>(StringComparer.Ordinal);
            Read(c, tx, $"SELECT code FROM {table}", r => before.Add(r.GetString(0)));

            var ids = new Dictionary<string, long>(StringComparer.Ordinal);
            var colList = string.Join(", ", cols);
            var parList = string.Join(", ", cols.Select((_, i) => "$p" + i.ToString(CultureInfo.InvariantCulture)));
            var setList = string.Join(", ", cols.Select(x => $"{x} = excluded.{x}"));
            var sql = $"INSERT INTO {table}(code, {colList}) VALUES ($code, {parList}) " +
                      $"ON CONFLICT(code) DO UPDATE SET {setList} RETURNING id";
            int added = 0, kept = 0;
            foreach (var (code, values) in rows)
            {
                using var cmd = c.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = sql;
                cmd.Parameters.AddWithValue("$code", code);
                for (var i = 0; i < values.Length; i++)
                    cmd.Parameters.AddWithValue("$p" + i.ToString(CultureInfo.InvariantCulture), values[i] ?? DBNull.Value);
                ids[code] = Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
                if (before.Contains(code)) kept++; else added++;
            }
            counts[table] = new CbTableCount(added, kept, before.Count(b => !ids.ContainsKey(b)));
            return ids;
        }

        private static void Prune(SqliteConnection c, SqliteTransaction tx, Dictionary<string, CbTableCount> counts,
            string table, Dictionary<string, long> keep)
        {
            var gone = new List<long>();
            Read(c, tx, $"SELECT id, code FROM {table}", r => { if (!keep.ContainsKey(r.GetString(1))) gone.Add(r.GetInt64(0)); });
            foreach (var id in gone) Exec(c, tx, $"DELETE FROM {table} WHERE id = $id", ("$id", id));
        }

        private static List<CbError> ForeignKeyCheck(SqliteConnection c, SqliteTransaction tx)
        {
            var errs = new List<CbError>();
            Read(c, tx, "PRAGMA foreign_key_check", r =>
                errs.Add(new CbError("$", string.Format(CultureInfo.InvariantCulture,
                    "foreign key violation: {0} rowid {1} → {2}", r.GetString(0), r.IsDBNull(1) ? "?" : r.GetValue(1), r.GetString(2)))));
            return errs;
        }

        // -------------------------------------------------------------- helpers

        private static JsonNode? Node(string json) => JsonNode.Parse(json);
        private static JsonNode? NodeOpt(string? json) => json is null ? null : JsonNode.Parse(json);
        private static string Compact(JsonNode? n) => n is null ? "{}" : n.ToJsonString(CompactOpts);
        private static string? CompactOpt(JsonNode? n) => n?.ToJsonString(CompactOpts);

        private static string? Str(SqliteDataReader r, int i) => r.IsDBNull(i) ? null : r.GetString(i);
        private static long? Lng(SqliteDataReader r, int i) => r.IsDBNull(i) ? null : r.GetInt64(i);

        private static void Exec(SqliteConnection c, string sql)
        {
            using var cmd = c.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }

        private static void Exec(SqliteConnection c, SqliteTransaction? tx, string sql, params (string, object?)[] ps)
        {
            using var cmd = c.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = sql;
            foreach (var (k, v) in ps) cmd.Parameters.AddWithValue(k, v ?? DBNull.Value);
            cmd.ExecuteNonQuery();
        }

        private static long Scalar(SqliteConnection c, SqliteTransaction? tx, string sql)
        {
            using var cmd = c.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = sql;
            return Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        private static void Read(SqliteConnection c, SqliteTransaction? tx, string sql, Action<SqliteDataReader> row,
            params (string, object?)[] ps)
        {
            using var cmd = c.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = sql;
            foreach (var (k, v) in ps) cmd.Parameters.AddWithValue(k, v ?? DBNull.Value);
            using var r = cmd.ExecuteReader();
            while (r.Read()) row(r);
        }
    }

    // ------------------------------------------------------------------ FK + consistency checks

    /// <summary>
    /// Everything JSON Schema cannot express: unique codes, code→row references (the FK map),
    /// slot-type kind per box, params_json against the slot type's schema, param scope rules.
    /// Each error points at the exact JSON path.
    /// </summary>
    internal sealed class CbSemanticCheck
    {
        private readonly CbConfigDoc _d;
        private readonly CbRegistryStore _store;
        private readonly List<CbError> _e;

        public CbSemanticCheck(CbConfigDoc d, CbRegistryStore store, List<CbError> errors)
        {
            _d = d; _store = store; _e = errors;
        }

        public void Run()
        {
            var slot = Index(_d.SlotTypes, x => x.Code, "$.slot_types");
            var src = Index(_d.Sources, x => x.Code, "$.sources");
            var eq = Index(_d.Equipment, x => x.Code, "$.equipment");
            var sig = Index(_d.Signals, x => x.Code, "$.signals");
            var grp = Index(_d.Groups, x => x.Code, "$.groups");
            var det = Index(_d.Detectors, x => x.Code, "$.detectors");
            var rs = Index(_d.Rulesets, x => x.Code, "$.rulesets");
            var snk = Index(_d.Sinks, x => x.Code, "$.sinks");
            _ = Index(_d.Params, x => x.Code, "$.params");

            for (var i = 0; i < _d.SlotTypes.Count; i++)
            {
                var p = CbJsonSchema.Index("$.slot_types", i);
                var full = _store.ResolveSlotSchema(_d.SlotTypes[i].SchemaFile);
                if (full is null) _e.Add(new CbError(p + ".schema_file", "must stay inside cb_schema/"));
                else _store.LoadSchema(full, p + ".schema_file", _e);
            }

            CheckSlots(_d.Sources, "$.sources", slot, "value", "tolerance");

            // code references inside params_json (seed_source → another value source)
            for (var i = 0; i < _d.Sources.Count; i++)
            {
                if (_d.Sources[i].Params is not System.Text.Json.Nodes.JsonObject po
                    || po["seed_source"] is not System.Text.Json.Nodes.JsonValue sv || !sv.TryGetValue<string>(out var ss)) continue;
                var p = CbJsonSchema.Index("$.sources", i) + ".params.seed_source";
                if (ss == _d.Sources[i].Code) _e.Add(new CbError(p, "must name another source"));
                else if (Ref(src, ss, p, "source") && slot.TryGetValue(_d.Sources[src[ss]].SlotType, out var sst)
                         && _d.SlotTypes[sst].Kind != "value")
                    _e.Add(new CbError(p, $"source '{ss}' is not a value source"));
            }
            CheckSlots(_d.Detectors, "$.detectors", slot, "detector");
            CheckSlots(_d.Sinks, "$.sinks", slot, "sink");

            for (var i = 0; i < _d.Signals.Count; i++)
            {
                var s = _d.Signals[i];
                var p = CbJsonSchema.Index("$.signals", i);
                if (s.Equipment is not null) Ref(eq, s.Equipment, p + ".equipment", "equipment");
                if (Ref(src, s.Source, p + ".source", "source") && slot.TryGetValue(_d.Sources[src[s.Source]].SlotType, out var st)
                    && _d.SlotTypes[st].Kind != "value")
                    _e.Add(new CbError(p + ".source", $"source '{s.Source}' is a {_d.SlotTypes[st].Kind} slot, signals need a value source"));
            }

            for (var i = 0; i < _d.Groups.Count; i++)
            {
                var g = _d.Groups[i];
                var p = CbJsonSchema.Index("$.groups", i);
                var pos = new HashSet<string>(StringComparer.Ordinal);
                var mem = new HashSet<string>(StringComparer.Ordinal);
                for (var j = 0; j < g.Members.Count; j++)
                {
                    var m = g.Members[j];
                    var mp = CbJsonSchema.Index(p + ".members", j);
                    Ref(eq, m.Equipment, mp + ".equipment", "equipment");
                    if (!pos.Add(m.Position)) _e.Add(new CbError(mp + ".position", $"duplicate position '{m.Position}' in group"));
                    if (!mem.Add(m.Equipment)) _e.Add(new CbError(mp + ".equipment", $"equipment '{m.Equipment}' listed twice in group"));
                }
            }

            for (var i = 0; i < _d.Rulesets.Count; i++)
            {
                var r = _d.Rulesets[i];
                var p = CbJsonSchema.Index("$.rulesets", i);
                var codes = new HashSet<string>(StringComparer.Ordinal);
                var ords = new HashSet<int>();
                for (var j = 0; j < r.Rules.Count; j++)
                {
                    var rp = CbJsonSchema.Index(p + ".rules", j);
                    if (!codes.Add(r.Rules[j].Code)) _e.Add(new CbError(rp + ".code", $"duplicate rule code '{r.Rules[j].Code}' in ruleset"));
                    if (!ords.Add(r.Rules[j].Ord)) _e.Add(new CbError(rp + ".ord", $"duplicate ord {r.Rules[j].Ord.ToString(CultureInfo.InvariantCulture)} in ruleset"));
                }
            }

            for (var i = 0; i < _d.Params.Count; i++) CheckParam(_d.Params[i], CbJsonSchema.Index("$.params", i), src, eq, sig, grp, det, rs, snk, slot);
        }

        private void CheckParam(CbParamDto x, string p,
            Dictionary<string, int> src, Dictionary<string, int> eq, Dictionary<string, int> sig, Dictionary<string, int> grp,
            Dictionary<string, int> det, Dictionary<string, int> rs, Dictionary<string, int> snk, Dictionary<string, int> slot)
        {
            Ref(det, x.Detector, p + ".detector", "detector");
            if (x.Ruleset is not null) Ref(rs, x.Ruleset, p + ".ruleset", "ruleset");
            else if (x.DefaultThen is not JsonObject)
                _e.Add(new CbError(p + ".default_then", "required when the param has no ruleset (otherwise no verdict can ever be made)"));
            Ref(snk, x.Sink, p + ".sink", "sink");

            if (x.ToleranceSource is not null && Ref(src, x.ToleranceSource, p + ".tolerance_source", "source")
                && slot.TryGetValue(_d.Sources[src[x.ToleranceSource]].SlotType, out var tst) && _d.SlotTypes[tst].Kind != "tolerance")
                _e.Add(new CbError(p + ".tolerance_source", $"source '{x.ToleranceSource}' is not a tolerance slot"));

            if (x.SpSignal is not null && Ref(sig, x.SpSignal, p + ".sp_signal", "signal") && _d.Signals[sig[x.SpSignal]].Role != "sp")
                _e.Add(new CbError(p + ".sp_signal", $"signal '{x.SpSignal}' has role '{_d.Signals[sig[x.SpSignal]].Role}', expected 'sp'"));

            if (x.Scope == "equipment")
            {
                if (x.Group is not null) _e.Add(new CbError(p + ".group", "must be absent when scope = equipment"));
                if (x.PvRole is not null) _e.Add(new CbError(p + ".pv_role", "only used when scope = group"));
                if (x.Equipment is null) _e.Add(new CbError(p + ".equipment", "required when scope = equipment"));
                else Ref(eq, x.Equipment, p + ".equipment", "equipment");
                if (x.PvSignal is null) _e.Add(new CbError(p + ".pv_signal", "required when scope = equipment"));
                else if (Ref(sig, x.PvSignal, p + ".pv_signal", "signal"))
                {
                    var s = _d.Signals[sig[x.PvSignal]];
                    if (s.Role == "sp") _e.Add(new CbError(p + ".pv_signal", $"signal '{x.PvSignal}' is a setpoint"));
                    if (x.Equipment is not null && s.Equipment is not null && s.Equipment != x.Equipment)
                        _e.Add(new CbError(p + ".pv_signal", $"signal '{x.PvSignal}' belongs to '{s.Equipment}', not '{x.Equipment}'"));
                }
            }
            else // group
            {
                if (x.Equipment is not null) _e.Add(new CbError(p + ".equipment", "must be absent when scope = group"));
                if (x.PvSignal is not null) _e.Add(new CbError(p + ".pv_signal", "must be absent when scope = group (use pv_role)"));
                if (x.PvRole is null) _e.Add(new CbError(p + ".pv_role", "required when scope = group"));
                if (x.Group is null) { _e.Add(new CbError(p + ".group", "required when scope = group")); return; }
                if (!Ref(grp, x.Group, p + ".group", "group")) return;

                var g = _d.Groups[grp[x.Group]];
                if (x.PvRole is not null)
                    foreach (var m in g.Members)
                        if (!_d.Signals.Any(s => s.Equipment == m.Equipment && s.Role == x.PvRole))
                            _e.Add(new CbError(p + ".pv_role",
                                $"group '{x.Group}' member {m.Position} ('{m.Equipment}') has no signal with role '{x.PvRole}'"));

                // design §6: settle_sec must cover swap_window_sec so the peer's trigger arrives before the verdict
                if (x.Settle is JsonObject so && so["settle_sec"] is JsonValue sv && sv.TryGetValue<double>(out var settle)
                    && settle < g.SwapWindowSec)
                    _e.Add(new CbError(p + ".settle.settle_sec",
                        $"must be >= group '{x.Group}' swap_window_sec ({g.SwapWindowSec.ToString(CultureInfo.InvariantCulture)})"));
            }
        }

        private void CheckSlots<T>(List<T> items, string basePath, Dictionary<string, int> slot, params string[] kinds) where T : CbSlotDto
        {
            for (var i = 0; i < items.Count; i++)
            {
                var it = items[i];
                var p = CbJsonSchema.Index(basePath, i);
                if (!Ref(slot, it.SlotType, p + ".slot_type", "slot type")) continue;
                var st = _d.SlotTypes[slot[it.SlotType]];
                if (!kinds.Contains(st.Kind))
                {
                    _e.Add(new CbError(p + ".slot_type", $"slot type '{st.Code}' is kind '{st.Kind}', expected {string.Join(" or ", kinds)}"));
                    continue;
                }
                var full = _store.ResolveSlotSchema(st.SchemaFile);
                if (full is null) continue; // reported on the slot type
                var schema = _store.LoadSchema(full, p + ".slot_type", new List<CbError>());
                if (schema is null) continue; // reported on the slot type
                var el = it.Params is null
                    ? JsonDocument.Parse("{}").RootElement.Clone()
                    : JsonSerializer.SerializeToElement(it.Params);
                _e.AddRange(schema.Validate(el, p + ".params"));
            }
        }

        private Dictionary<string, int> Index<T>(List<T> items, Func<T, string> code, string basePath)
        {
            var map = new Dictionary<string, int>(StringComparer.Ordinal);
            for (var i = 0; i < items.Count; i++)
            {
                var c = code(items[i]);
                if (!map.TryAdd(c, i))
                    _e.Add(new CbError(CbJsonSchema.Index(basePath, i) + ".code",
                        $"duplicate code '{c}' (first at {CbJsonSchema.Index(basePath, map[c])})"));
            }
            return map;
        }

        private bool Ref(Dictionary<string, int> map, string code, string path, string what)
        {
            if (map.ContainsKey(code)) return true;
            _e.Add(new CbError(path, $"unknown {what} '{code}'"));
            return false;
        }
    }

    /// <summary>
    /// SQLite cannot drop NOT NULL or add a constrained column in place, so a table whose live columns are older than
    /// its CREATE statement is rebuilt (sqlite.org/lang_altertable.html "making other kinds of table schema changes"):
    /// foreign keys off → create new → copy common columns → drop old → rename → foreign_key_check → commit.
    /// Rows that reference the table keep their ids. Indexes go with the old table: re-run the DDL afterwards.
    /// </summary>
    internal static class CbSchemaMigration
    {
        public static bool RebuildIfNeeded(SqliteConnection c, string ddl, string table,
                                           Func<IReadOnlyDictionary<string, bool>, bool> needs)
        {
            var cols = Columns(c, null, table);
            if (cols.Count == 0 || !needs(cols)) return false;

            var head = "CREATE TABLE IF NOT EXISTS " + table + " (";
            var start = ddl.IndexOf(head, StringComparison.Ordinal);
            var end = start < 0 ? -1 : ddl.IndexOf("\n);", start, StringComparison.Ordinal);
            if (end < 0) throw new InvalidOperationException($"no CREATE TABLE for {table} in the DDL");
            var tmp = table + "__rebuild";
            var create = "CREATE TABLE " + tmp + " (" + ddl.Substring(start + head.Length, end + 3 - (start + head.Length));

            Exec(c, null, "PRAGMA foreign_keys = OFF");
            try
            {
                using var tx = c.BeginTransaction();
                Exec(c, tx, "DROP TABLE IF EXISTS " + tmp);
                Exec(c, tx, create);
                var common = string.Join(", ", Columns(c, tx, tmp).Keys.Where(cols.ContainsKey));
                Exec(c, tx, $"INSERT INTO {tmp} ({common}) SELECT {common} FROM {table}");
                Exec(c, tx, "DROP TABLE " + table);
                Exec(c, tx, $"ALTER TABLE {tmp} RENAME TO {table}");
                using (var chk = c.CreateCommand())
                {
                    chk.Transaction = tx;
                    chk.CommandText = "PRAGMA foreign_key_check";
                    using var r = chk.ExecuteReader();
                    if (r.Read()) throw new InvalidOperationException($"rebuild of {table} breaks a foreign key in {r.GetString(0)}");
                }
                tx.Commit();
            }
            finally { Exec(c, null, "PRAGMA foreign_keys = ON"); }
            return true;
        }

        /// <summary>column name → NOT NULL, in table order.</summary>
        private static Dictionary<string, bool> Columns(SqliteConnection c, SqliteTransaction? tx, string table)
        {
            var d = new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase);
            using var cmd = c.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = $"PRAGMA table_info({table})";
            using var r = cmd.ExecuteReader();
            while (r.Read()) d[r.GetString(1)] = r.GetInt64(3) != 0;
            return d;
        }

        private static void Exec(SqliteConnection c, SqliteTransaction? tx, string sql)
        {
            using var cmd = c.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }
}
