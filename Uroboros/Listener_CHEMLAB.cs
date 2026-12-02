// /api/chemlab/* — Chem lab QC backend for LabVenture (bottle receipt, mixing, analysis attempts,
// external-lab sends, สคบ-14 memo, compensation cases, operator offsets).
//
// Contract : LabVenture/handoff/chem_lab_backend_spec.md
// Reference: LabVenture/server/services/chemLabMock.js (this file is a line-by-line port)
//
//   chem.db     → READ-ONLY source (WDATA + SIDECAR_* + COMPANY), active snapshot via
//                 MdbReaderSafe.ResolveActiveChemDbPath; reopened every request (snapshots rotate)
//   chemlab.db  → LAB_* tables, next to Uroboros.exe. NOT data.db: data.db is replaced
//                 wholesale by DB_download (Drive sync), which would wipe lab records.
//
// Workflow (re-design 27/10): receiving and mixing are separate steps.
//   bottle (received) ──< LAB_COMPOSITE_BOTTLE >── composite (many per day×chemical×company, bottles may overlap)
//   composite → attempts (in-house, or external lab via LAB_EXT_SEND) → final (per composite, changeable,
//   tagged with who chose it) → fail: case over the trips the user picked → สคบ-14 (user picks the composites)
//
// LabVenture proxy owns auth/role, quality spec + verdicts, task templates and CAR creation.
// Every write request carries body.actor {name, role} and body.ts (Thai time ISO).
using System.Net;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Web;
using Microsoft.Data.Sqlite;
using Row = System.Collections.Generic.Dictionary<string, object?>;

namespace Uroboros
{
    public sealed class ChemLabException : Exception
    {
        public int Status { get; }
        public ChemLabException(int status, string message) : base(message) { Status = status; }
    }

    public sealed class ChemLabRequest
    {
        public string Method { get; init; } = "GET";
        public string Path { get; init; } = "/";
        public Dictionary<string, string> Query { get; init; } = new();
        public JsonElement Body { get; init; }          // default = Undefined (no body)
        public string? Actor { get; init; }
        public string Ts { get; init; } = "";
    }

    public sealed class ChemLabService : IDisposable
    {
        static readonly Dictionary<string, string> PRODUCT_CHEM = new() { ["01"] = "ALUM", ["03"] = "PACL" };
        static readonly Dictionary<string, string> CHEM_PRODUCT = new() { ["ALUM"] = "01", ["PACL"] = "03" };

        public static readonly JsonSerializerOptions JsonOpt = new()
        {
            PropertyNamingPolicy = null,
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        static string CompositeDdl(string name) => $"""
            CREATE TABLE IF NOT EXISTS {name} (
              id               INTEGER PRIMARY KEY AUTOINCREMENT,
              sample_date      TEXT NOT NULL,
              chemical         TEXT NOT NULL,
              company          TEXT NOT NULL,
              seq              INTEGER NOT NULL DEFAULT 1,
              n_bottles        INTEGER NOT NULL DEFAULT 0,
              note             TEXT,
              test_source      TEXT,
              final_attempt_id INTEGER,
              verdict          TEXT NOT NULL DEFAULT 'pending',
              memo_id          INTEGER,
              finalized_by TEXT, finalized_at TEXT,
              created_by TEXT, created_at TEXT,
              updated_by TEXT, updated_at TEXT,
              deleted_by TEXT, deleted_at TEXT, delete_reason TEXT
            );
            """;

        static readonly string[] COMPOSITE_COLS =
        {
            "id", "sample_date", "chemical", "company", "seq", "n_bottles", "note", "test_source", "final_attempt_id",
            "verdict", "memo_id", "finalized_by", "finalized_at", "created_by", "created_at", "updated_by", "updated_at",
            "deleted_by", "deleted_at", "delete_reason",
        };

        static readonly string LAB_DDL = """
            CREATE TABLE IF NOT EXISTS LAB_BOTTLE (
              ticket1      TEXT PRIMARY KEY,
              dayin        TEXT NOT NULL,
              chemical     TEXT NOT NULL,
              company      TEXT NOT NULL,
              status       TEXT NOT NULL CHECK (status IN ('received','not_received')),
              remark       TEXT,
              composite_id INTEGER,
              received_by  TEXT, received_at TEXT,
              updated_by   TEXT, updated_at  TEXT
            );
            """ + CompositeDdl("LAB_COMPOSITE") + """
            CREATE TABLE IF NOT EXISTS LAB_COMPOSITE_BOTTLE (
              composite_id INTEGER NOT NULL,
              ticket1      TEXT NOT NULL,
              PRIMARY KEY (composite_id, ticket1)
            );
            CREATE TABLE IF NOT EXISTS LAB_ATTEMPT (
              id                 INTEGER PRIMARY KEY AUTOINCREMENT,
              composite_id       INTEGER NOT NULL,
              attempt_no         INTEGER NOT NULL,
              test_source        TEXT NOT NULL,
              ext_lab            TEXT,
              ext_report_no      TEXT,
              attachment_ref     TEXT,
              temp_c_rd          REAL,
              values_json        TEXT NOT NULL,
              param_verdict_json TEXT NOT NULL,
              verdict            TEXT NOT NULL,
              key_param          TEXT, key_value REAL, key_min REAL,
              remark             TEXT,
              tested_by TEXT, tested_at TEXT
            );
            CREATE TABLE IF NOT EXISTS LAB_EXT_SEND (
              id            INTEGER PRIMARY KEY AUTOINCREMENT,
              composite_id  INTEGER NOT NULL,
              lab_name      TEXT NOT NULL,
              note          TEXT,
              status        TEXT NOT NULL DEFAULT 'sent',
              sent_by TEXT, sent_at TEXT,
              attempt_id    INTEGER,
              resulted_by TEXT, resulted_at TEXT,
              cancelled_by TEXT, cancelled_at TEXT, cancel_reason TEXT
            );
            CREATE TABLE IF NOT EXISTS LAB_MEMO (
              id          INTEGER PRIMARY KEY AUTOINCREMENT,
              doc_no      TEXT NOT NULL UNIQUE,
              doc_date    TEXT,
              chemical    TEXT NOT NULL,
              period_from TEXT NOT NULL,
              period_to   TEXT NOT NULL,
              n_samples   INTEGER NOT NULL,
              m_analyzed  INTEGER NOT NULL,
              addressee   TEXT,
              spec_ref    TEXT,
              conclusion  TEXT,
              created_by TEXT, created_at TEXT
            );
            CREATE TABLE IF NOT EXISTS LAB_CASE (
              id              INTEGER PRIMARY KEY AUTOINCREMENT,
              composite_id    INTEGER NOT NULL,
              chemical        TEXT NOT NULL,
              company         TEXT NOT NULL,
              suggested_kg    REAL NOT NULL,
              target_kg       REAL NOT NULL,
              override_reason TEXT,
              status          TEXT NOT NULL DEFAULT 'open',
              car_key         TEXT,
              opened_by TEXT, opened_at TEXT,
              closed_at       TEXT,
              cancel_reason   TEXT
            );
            CREATE TABLE IF NOT EXISTS LAB_CASE_TICKET (
              case_id INTEGER NOT NULL,
              ticket1 TEXT NOT NULL,
              net_kg  REAL,
              PRIMARY KEY (case_id, ticket1)
            );
            CREATE TABLE IF NOT EXISTS LAB_CASE_TASK (
              id       INTEGER PRIMARY KEY AUTOINCREMENT,
              case_id  INTEGER NOT NULL,
              seq      INTEGER NOT NULL,
              title    TEXT NOT NULL,
              source   TEXT NOT NULL,
              auto_key TEXT,
              done_by TEXT, done_at TEXT,
              remark   TEXT
            );
            CREATE TABLE IF NOT EXISTS LAB_OFFSET (
              id        INTEGER PRIMARY KEY AUTOINCREMENT,
              case_id   INTEGER NOT NULL,
              ticket1   TEXT NOT NULL,
              offset_kg REAL NOT NULL,
              net_kg    REAL,
              remark    TEXT,
              by_user TEXT, at TEXT
            );
            CREATE TABLE IF NOT EXISTS LAB_AUDIT (
              id          INTEGER PRIMARY KEY AUTOINCREMENT,
              ts          TEXT NOT NULL,
              user        TEXT,
              entity      TEXT NOT NULL,
              entity_id   TEXT NOT NULL,
              action      TEXT NOT NULL,
              before_json TEXT,
              after_json  TEXT,
              reason      TEXT
            );
            """;

        // after Migrate() (LAB_COMPOSITE may be rebuilt there)
        const string LAB_INDEX = """
            CREATE INDEX IF NOT EXISTS IX_LAB_BOTTLE_DAY ON LAB_BOTTLE(dayin, chemical, company);
            CREATE INDEX IF NOT EXISTS IX_LAB_BOTTLE_COMP ON LAB_BOTTLE(composite_id);
            CREATE INDEX IF NOT EXISTS IX_LAB_COMPOSITE_DAY ON LAB_COMPOSITE(sample_date, chemical, company);
            CREATE INDEX IF NOT EXISTS IX_LAB_COMP_BOTTLE_TICKET ON LAB_COMPOSITE_BOTTLE(ticket1);
            CREATE INDEX IF NOT EXISTS IX_LAB_EXT_SEND_COMP ON LAB_EXT_SEND(composite_id);
            CREATE INDEX IF NOT EXISTS IX_LAB_ATTEMPT_COMP ON LAB_ATTEMPT(composite_id);
            CREATE INDEX IF NOT EXISTS IX_LAB_OFFSET_CASE ON LAB_OFFSET(case_id);
            CREATE INDEX IF NOT EXISTS IX_LAB_OFFSET_TICKET ON LAB_OFFSET(ticket1);
            CREATE INDEX IF NOT EXISTS IX_LAB_AUDIT_ENTITY ON LAB_AUDIT(entity, entity_id);
            """;

        const string WDATA_SEL = "SELECT TICKET1, TICKET2, TRUCK, PRODUCT, COMPANY, DAYIN, TMIN, DAYOUT, TMOUT, W1, W2 " +
                                 "FROM WDATA WHERE STAT = '2' AND PRODUCT IN ('01','03')";

        readonly SqliteConnection _lab;
        readonly SqliteConnection _chem;
        ChemLabRequest _ctx = new();
        Dictionary<string, string>? _companies;

        public ChemLabService(string labDbPath, string chemDbPath)
        {
            _lab = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = labDbPath,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Pooling = false,
            }.ToString());
            _lab.Open();
            Exec(_lab, "PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;");
            Exec(_lab, LAB_DDL);
            Migrate();
            Exec(_lab, LAB_INDEX);
            _chem = SqliteUtil.OpenReadOnly(chemDbPath);
        }

        // Columns added after the first release (edit/delete attempt, void offset/memo, case scope)
        static readonly (string table, (string name, string def)[] cols)[] MIGRATIONS =
        {
            ("LAB_ATTEMPT", new[] { ("updated_by", "TEXT"), ("updated_at", "TEXT"), ("deleted_by", "TEXT"), ("deleted_at", "TEXT"), ("delete_reason", "TEXT") }),
            ("LAB_OFFSET",  new[] { ("voided_by", "TEXT"), ("voided_at", "TEXT"), ("void_reason", "TEXT") }),
            ("LAB_MEMO",    new[] { ("status", "TEXT NOT NULL DEFAULT 'active'"), ("voided_by", "TEXT"), ("voided_at", "TEXT"), ("void_reason", "TEXT") }),
            ("LAB_CASE",    new[] { ("scope", "TEXT") }),
        };

        void Migrate()
        {
            MigrateCompositeTable();
            foreach (var (table, cols) in MIGRATIONS)
            {
                var have = All(_lab, $"PRAGMA table_info({table})").Select(r => S(r, "name")).ToHashSet();
                foreach (var (name, def) in cols)
                    if (!have.Contains(name)) Exec(_lab, $"ALTER TABLE {table} ADD COLUMN {name} {def}");
            }
        }

        // One-time (27/10): LAB_COMPOSITE had UNIQUE(sample_date, chemical, company) and bottles pointed at their single
        // composite (LAB_BOTTLE.composite_id). Rebuild the table without the constraint (ids kept), move membership into
        // LAB_COMPOSITE_BOTTLE, and tag existing finals with who chose them (from the audit log).
        void MigrateCompositeTable()
        {
            var sql = S(One(_lab, "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'LAB_COMPOSITE'"), "sql") ?? "";
            if (sql.IndexOf("UNIQUE", StringComparison.OrdinalIgnoreCase) < 0) return;
            var old = All(_lab, "PRAGMA table_info(LAB_COMPOSITE)").Select(r => S(r, "name")).ToHashSet();
            var cols = string.Join(", ", COMPOSITE_COLS.Where(old.Contains));
            Exec(_lab, "BEGIN IMMEDIATE");
            try
            {
                Exec(_lab, CompositeDdl("LAB_COMPOSITE_NEW"));
                Exec(_lab, $"INSERT INTO LAB_COMPOSITE_NEW ({cols}) SELECT {cols} FROM LAB_COMPOSITE");
                Exec(_lab, "DROP TABLE LAB_COMPOSITE");
                Exec(_lab, "ALTER TABLE LAB_COMPOSITE_NEW RENAME TO LAB_COMPOSITE");
                Exec(_lab, "INSERT OR IGNORE INTO LAB_COMPOSITE_BOTTLE (composite_id, ticket1) SELECT composite_id, ticket1 FROM LAB_BOTTLE WHERE composite_id IS NOT NULL");
                Exec(_lab, "UPDATE LAB_BOTTLE SET composite_id = NULL WHERE composite_id IS NOT NULL");
                Exec(_lab, """
                    UPDATE LAB_COMPOSITE SET
                      finalized_by = (SELECT user FROM LAB_AUDIT WHERE entity = 'composite' AND entity_id = CAST(LAB_COMPOSITE.id AS TEXT) AND action = 'final' ORDER BY id DESC LIMIT 1),
                      finalized_at = (SELECT ts   FROM LAB_AUDIT WHERE entity = 'composite' AND entity_id = CAST(LAB_COMPOSITE.id AS TEXT) AND action = 'final' ORDER BY id DESC LIMIT 1)
                    WHERE final_attempt_id IS NOT NULL
                    """);
                Exec(_lab, "COMMIT");
            }
            catch
            {
                try { Exec(_lab, "ROLLBACK"); } catch { }
                throw;
            }
        }

        public void Dispose()
        {
            _chem.Dispose();
            _lab.Dispose();
        }

        // ── errors ─────────────────────────────────────────────────────────
        static ChemLabException Bad(string msg) => new(400, msg);
        static ChemLabException Conflict(string msg) => new(409, msg);
        static ChemLabException NotFound(string msg = "Not found") => new(404, msg);

        // ── sql helpers (SQL uses '?' placeholders like the Node mock) ──────
        static void Bind(SqliteCommand cmd, string sql, object?[] p)
        {
            var sb = new StringBuilder(sql.Length + p.Length * 3);
            int n = 0;
            foreach (var ch in sql)
            {
                if (ch == '?') { sb.Append("$p").Append(n++); }
                else sb.Append(ch);
            }
            if (n != p.Length) throw new InvalidOperationException($"SQL expects {n} params, got {p.Length}");
            cmd.CommandText = sb.ToString();
            for (int i = 0; i < p.Length; i++)
            {
                var v = p[i] switch { null => DBNull.Value, bool b => b ? 1L : 0L, var x => x };
                cmd.Parameters.AddWithValue("$p" + i, v);
            }
        }

        static void Exec(SqliteConnection db, string sql)
        {
            using var cmd = db.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }

        static List<Row> All(SqliteConnection db, string sql, params object?[] p)
        {
            using var cmd = db.CreateCommand();
            Bind(cmd, sql, p);
            using var rdr = cmd.ExecuteReader();
            var rows = new List<Row>();
            while (rdr.Read())
            {
                var r = new Row(rdr.FieldCount);
                for (int i = 0; i < rdr.FieldCount; i++)
                    r[rdr.GetName(i)] = rdr.IsDBNull(i) ? null : rdr.GetValue(i);
                rows.Add(r);
            }
            return rows;
        }

        static Row? One(SqliteConnection db, string sql, params object?[] p) => All(db, sql, p).FirstOrDefault();

        static long Run(SqliteConnection db, string sql, params object?[] p)
        {
            using var cmd = db.CreateCommand();
            Bind(cmd, sql, p);
            cmd.ExecuteNonQuery();
            using var id = db.CreateCommand();
            id.CommandText = "SELECT last_insert_rowid()";
            return Convert.ToInt64(id.ExecuteScalar());
        }

        static string Qs(int n) => string.Join(",", Enumerable.Repeat("?", n));

        // ── row accessors ───────────────────────────────────────────────────
        static string? S(Row? r, string k) => r != null && r.TryGetValue(k, out var v) && v != null ? Convert.ToString(v, System.Globalization.CultureInfo.InvariantCulture) : null;
        static long? L(Row? r, string k) => r != null && r.TryGetValue(k, out var v) && v != null ? Convert.ToInt64(v) : null;
        static double? D(Row? r, string k) => r != null && r.TryGetValue(k, out var v) && v != null ? Convert.ToDouble(v) : null;
        static long N(Row r) => L(r, "n") ?? 0;
        static double Sum(Row r) => D(r, "s") ?? 0;
        static Row With(Row r, params (string k, object? v)[] extra)
        {
            var o = new Row(r);
            foreach (var (k, v) in extra) o[k] = v;
            return o;
        }
        // JS Math.round semantics (half up toward +∞)
        static double JsRound(double n) => Math.Floor(n + 0.5);
        static double Round1(double n) => Math.Floor(n * 10 + 0.5) / 10;

        // ── body accessors (JS-like semantics) ──────────────────────────────
        JsonElement? BGet(string k) => BGet(_ctx.Body, k);
        static JsonElement? BGet(JsonElement obj, string k) =>
            obj.ValueKind == JsonValueKind.Object && obj.TryGetProperty(k, out var v) ? v : null;

        static string? JStr(JsonElement? v) => v is not { } e ? null : e.ValueKind switch
        {
            JsonValueKind.String => e.GetString(),
            JsonValueKind.Null or JsonValueKind.Undefined => null,
            _ => e.GetRawText(),
        };
        // `x || null` for strings
        static string? Truthy(string? s) => string.IsNullOrEmpty(s) ? null : s;
        // JS Number(x): missing → NaN, null → 0, "" → 0, numeric string → value
        static double JsNumber(JsonElement? v)
        {
            if (v is not { } e) return double.NaN;
            switch (e.ValueKind)
            {
                case JsonValueKind.Number: return e.GetDouble();
                case JsonValueKind.Null: return 0;
                case JsonValueKind.True: return 1;
                case JsonValueKind.False: return 0;
                case JsonValueKind.String:
                    var s = (e.GetString() ?? "").Trim();
                    if (s == "") return 0;
                    return double.TryParse(s, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var d) ? d : double.NaN;
                default: return double.NaN;
            }
        }
        // `x ?? null` scalar pass-through for numeric columns
        static object? JScalar(JsonElement? v) => v is not { } e ? null : e.ValueKind switch
        {
            JsonValueKind.Number => e.GetDouble(),
            JsonValueKind.String => e.GetString(),
            JsonValueKind.True => 1L,
            JsonValueKind.False => 0L,
            _ => null,
        };
        static long? JLong(JsonElement? v)
        {
            var d = JsNumber(v);
            return double.IsNaN(d) || double.IsInfinity(d) ? null : (long)d;
        }
        static string JObjText(JsonElement? v) =>
            v is { ValueKind: JsonValueKind.Object or JsonValueKind.Array } e ? e.GetRawText() : "{}";
        // array of scalars → strings; anything else → null
        static List<string>? JStrList(JsonElement? v) =>
            v is { ValueKind: JsonValueKind.Array } e
                ? e.EnumerateArray().Select(x => x.ValueKind == JsonValueKind.String ? x.GetString() ?? "" : x.GetRawText()).ToList()
                : null;

        static JsonElement ParseJson(string? text)
        {
            using var doc = JsonDocument.Parse(string.IsNullOrEmpty(text) ? "{}" : text);
            return doc.RootElement.Clone();
        }

        void Audit(string entity, object entityId, string action, object? before, object? after, string? reason = null)
        {
            Run(_lab,
                "INSERT INTO LAB_AUDIT (ts,user,entity,entity_id,action,before_json,after_json,reason) VALUES (?,?,?,?,?,?,?,?)",
                _ctx.Ts, _ctx.Actor, entity, Convert.ToString(entityId, System.Globalization.CultureInfo.InvariantCulture), action,
                before != null ? JsonSerializer.Serialize(before, JsonOpt) : null,
                after != null ? JsonSerializer.Serialize(after, JsonOpt) : null,
                Truthy(reason));
        }

        // ── chem.db readers (read-only) ─────────────────────────────────────
        string? CompanyName(string? code)
        {
            if (_companies == null)
            {
                _companies = new();
                foreach (var r in All(_chem, "SELECT CODE, NAME FROM COMPANY"))
                {
                    var c = S(r, "CODE");
                    if (c != null) _companies[c] = S(r, "NAME") ?? c;
                }
            }
            return code != null && _companies.TryGetValue(code, out var n) ? n : code;
        }

        Row WdataRow(Row r)
        {
            var w1 = D(r, "W1");
            var w2 = D(r, "W2");
            var product = S(r, "PRODUCT");
            return new Row
            {
                ["ticket1"] = S(r, "TICKET1"),
                ["ticket2"] = S(r, "TICKET2"),
                ["plate"] = S(r, "TRUCK"),
                ["product"] = product,
                ["chemical"] = product != null && PRODUCT_CHEM.TryGetValue(product, out var ch) ? ch : null,
                ["company"] = S(r, "COMPANY"),
                ["company_name"] = CompanyName(S(r, "COMPANY")),
                ["dayin"] = S(r, "DAYIN"),
                ["tmin"] = S(r, "TMIN"),
                ["dayout"] = S(r, "DAYOUT"),
                ["tmout"] = S(r, "TMOUT"),
                ["w1"] = w1,
                ["w2"] = w2,
                ["net_kg"] = w1.HasValue && w2.HasValue ? Math.Abs(w1.Value - w2.Value) : null,
            };
        }

        List<Row> WdataByDate(string date) =>
            All(_chem, WDATA_SEL + " AND DAYIN = ? ORDER BY TICKET1", date).Select(WdataRow).ToList();

        // trips of one sample group (day × chemical × company)
        List<Row> WdataOfGroup(string? date, string? chemical, string? company) =>
            All(_chem, WDATA_SEL + " AND DAYIN = ? AND PRODUCT = ? AND COMPANY = ? ORDER BY TICKET1",
                date, CHEM_PRODUCT.GetValueOrDefault(chemical ?? ""), company).Select(WdataRow).ToList();

        Row? WdataByTicket(string ticket1)
        {
            var r = One(_chem, WDATA_SEL + " AND TICKET1 = ?", ticket1);
            return r != null ? WdataRow(r) : null;
        }

        Dictionary<string, Row> WdataByTickets(IEnumerable<string?> tickets)
        {
            var list = tickets.Where(t => t != null).Cast<object?>().Distinct().ToArray();
            var outp = new Dictionary<string, Row>();
            if (list.Length == 0) return outp;
            foreach (var r in All(_chem, WDATA_SEL + $" AND TICKET1 IN ({Qs(list.Length)})", list))
            {
                var w = WdataRow(r);
                outp[(string)w["ticket1"]!] = w;
            }
            return outp;
        }

        Dictionary<string, Row> SidecarByTickets(IEnumerable<string?> tickets)
        {
            var list = tickets.Where(t => t != null).Cast<object?>().Distinct().ToArray();
            var outp = new Dictionary<string, Row>();
            if (list.Length == 0) return outp;
            List<Row> unloads;
            try
            {
                unloads = All(_chem, $"SELECT * FROM SIDECAR_UNLOAD WHERE TICKET1 IN ({Qs(list.Length)})", list);
            }
            catch (SqliteException) { return outp; } // older chem.db without SIDECAR tables
            foreach (var u in unloads)
            {
                var fills = All(_chem, "SELECT TANK, LEVEL_BEFORE, LEVEL_AFTER, AFTER_AT FROM SIDECAR_FILL WHERE UNLOAD_ID = ? ORDER BY SEQ", u["ID"])
                    .Select(f => new Row
                    {
                        ["tank"] = f["TANK"], ["before"] = f["LEVEL_BEFORE"], ["after"] = f["LEVEL_AFTER"], ["after_at"] = f["AFTER_AT"],
                    }).ToList();
                var t = S(u, "TICKET1");
                if (t == null) continue;
                outp[t] = new Row
                {
                    ["id"] = u["ID"], ["sg"] = u["SG"], ["temp_c"] = u["TEMP_C"],
                    ["bill_book"] = u["BILL_BOOK"], ["bill_no"] = u["BILL_NO"],
                    ["is_complete"] = (L(u, "IS_COMPLETE") ?? 0) != 0,
                    ["created_by"] = u["CREATED_BY"], ["updated_at"] = u["UPDATED_AT"],
                    ["fills"] = fills,
                };
            }
            return outp;
        }

        // ── lab db helpers ──────────────────────────────────────────────────
        const string LIVE_ATTEMPT = "deleted_at IS NULL";
        const string LIVE_OFFSET = "voided_at IS NULL";
        const string LIVE_COMP = "deleted_at IS NULL";

        long AttemptCount(long compositeId) =>
            N(One(_lab, $"SELECT COUNT(*) n FROM LAB_ATTEMPT WHERE composite_id = ? AND {LIVE_ATTEMPT}", compositeId)!);

        // numbering continues over deleted attempts so attempt_no never repeats
        long NextAttemptNo(long compositeId) =>
            N(One(_lab, "SELECT COALESCE(MAX(attempt_no),0)+1 n FROM LAB_ATTEMPT WHERE composite_id = ?", compositeId)!);

        List<Row?> LiveAttempts(object? compositeId) =>
            All(_lab, $"SELECT * FROM LAB_ATTEMPT WHERE composite_id = ? AND {LIVE_ATTEMPT} ORDER BY attempt_no", compositeId).Select(ParseAttempt).ToList();

        List<string> CompositeTickets(long compositeId) =>
            All(_lab, "SELECT ticket1 FROM LAB_COMPOSITE_BOTTLE WHERE composite_id = ? ORDER BY ticket1", compositeId).Select(r => S(r, "ticket1")!).ToList();

        // live composites that contain the bottle
        List<Row> CompositesOfTicket(string ticket1) =>
            All(_lab, $"SELECT c.* FROM LAB_COMPOSITE c JOIN LAB_COMPOSITE_BOTTLE cb ON cb.composite_id = c.id WHERE cb.ticket1 = ? AND c.{LIVE_COMP} ORDER BY c.seq", ticket1);

        Row LiveComposite(long id) =>
            One(_lab, $"SELECT * FROM LAB_COMPOSITE WHERE id = ? AND {LIVE_COMP}", id) ?? throw NotFound("ไม่พบขวดผสม");

        // Bottles (membership) and the final attempt are locked once the composite has a final result
        static bool CompositeLocked(Row? c) => L(c, "final_attempt_id") is > 0;

        Row? ActiveCase(long compositeId) =>
            One(_lab, "SELECT * FROM LAB_CASE WHERE composite_id = ? AND status != 'cancelled' ORDER BY id DESC LIMIT 1", compositeId);

        void RecountComposite(long compositeId)
        {
            var n = N(One(_lab, "SELECT COUNT(*) n FROM LAB_COMPOSITE_BOTTLE cb JOIN LAB_BOTTLE b ON b.ticket1 = cb.ticket1 WHERE cb.composite_id = ? AND b.status = 'received'", compositeId)!);
            Run(_lab, "UPDATE LAB_COMPOSITE SET n_bottles = ? WHERE id = ?", n, compositeId);
        }

        static Row? ParseAttempt(Row? a)
        {
            if (a == null) return null;
            var o = new Row(a);
            o["values"] = ParseJson(S(a, "values_json"));
            o["param_verdicts"] = ParseJson(S(a, "param_verdict_json"));
            o.Remove("values_json");
            o.Remove("param_verdict_json");
            return o;
        }

        double OffsetSum(long caseId) => Sum(One(_lab, $"SELECT COALESCE(SUM(offset_kg),0) s FROM LAB_OFFSET WHERE case_id = ? AND {LIVE_OFFSET}", caseId)!);
        double TicketOffsetSum(string ticket1) => Sum(One(_lab, $"SELECT COALESCE(SUM(offset_kg),0) s FROM LAB_OFFSET WHERE ticket1 = ? AND {LIVE_OFFSET}", ticket1)!);

        string? MemoDocNo(long? memoId) =>
            memoId is > 0 ? S(One(_lab, "SELECT doc_no FROM LAB_MEMO WHERE id = ?", memoId.Value), "doc_no") : null;

        long ExtPending(long compositeId) =>
            N(One(_lab, "SELECT COUNT(*) n FROM LAB_EXT_SEND WHERE composite_id = ? AND status = 'sent'", compositeId)!);

        // Compact composite for lists / boards
        Row CompositeSummary(Row c)
        {
            var id = L(c, "id")!.Value;
            var ac = ActiveCase(id);
            return new Row
            {
                ["id"] = id, ["sample_date"] = c["sample_date"], ["chemical"] = c["chemical"], ["company"] = c["company"],
                ["company_name"] = CompanyName(S(c, "company")),
                ["seq"] = c["seq"], ["n_bottles"] = c["n_bottles"], ["note"] = c["note"], ["tickets"] = CompositeTickets(id),
                ["attempts"] = AttemptCount(id), ["ext_pending"] = ExtPending(id),
                ["final_attempt_id"] = c["final_attempt_id"], ["verdict"] = c["verdict"],
                ["finalized_by"] = c["finalized_by"], ["finalized_at"] = c["finalized_at"],
                ["memo_id"] = c["memo_id"], ["memo_doc_no"] = MemoDocNo(L(c, "memo_id")),
                ["created_by"] = c["created_by"], ["created_at"] = c["created_at"],
                ["updated_by"] = c["updated_by"], ["updated_at"] = c["updated_at"],
                ["case"] = ac != null ? new Row
                {
                    ["id"] = ac["id"], ["status"] = ac["status"], ["target_kg"] = ac["target_kg"],
                    ["remaining_kg"] = Round1((D(ac, "target_kg") ?? 0) - OffsetSum(L(ac, "id")!.Value)),
                } : null,
            };
        }

        // Sync the auto task (offset_complete) with remaining kg, then close the case if every task is done
        void SyncCaseState(long caseId)
        {
            var c = One(_lab, "SELECT * FROM LAB_CASE WHERE id = ?", caseId);
            if (c == null || S(c, "status") != "open") return;
            var remaining = (D(c, "target_kg") ?? 0) - OffsetSum(caseId);
            var auto = One(_lab, "SELECT * FROM LAB_CASE_TASK WHERE case_id = ? AND auto_key = 'offset_complete'", caseId);
            if (auto != null)
            {
                var done = S(auto, "done_at") != null;
                if (remaining <= 0 && !done)
                    Run(_lab, "UPDATE LAB_CASE_TASK SET done_by = ?, done_at = ? WHERE id = ?", "system", _ctx.Ts, auto["id"]);
                else if (remaining > 0 && done)
                    Run(_lab, "UPDATE LAB_CASE_TASK SET done_by = NULL, done_at = NULL WHERE id = ?", auto["id"]);
            }
            var pending = N(One(_lab, "SELECT COUNT(*) n FROM LAB_CASE_TASK WHERE case_id = ? AND done_at IS NULL", caseId)!);
            if (pending == 0)
            {
                Run(_lab, "UPDATE LAB_CASE SET status = 'closed', closed_at = ? WHERE id = ?", _ctx.Ts, caseId);
                Audit("case", caseId, "close", null, new Row { ["status"] = "closed" });
            }
        }

        Row CaseSummary(Row c)
        {
            var id = L(c, "id")!.Value;
            var offset = OffsetSum(id);
            var t = One(_lab, "SELECT COUNT(*) total, SUM(done_at IS NOT NULL) done FROM LAB_CASE_TASK WHERE case_id = ?", id)!;
            var comp = One(_lab, "SELECT sample_date, seq FROM LAB_COMPOSITE WHERE id = ?", c["composite_id"]);
            var n = One(_lab, "SELECT COUNT(*) n, COALESCE(SUM(net_kg),0) kg FROM LAB_CASE_TICKET WHERE case_id = ?", id)!;
            return With(c,
                ("company_name", CompanyName(S(c, "company"))),
                ("sample_date", S(comp, "sample_date")),
                ("composite_seq", L(comp, "seq")),
                ("offset_kg", offset),
                ("remaining_kg", Round1((D(c, "target_kg") ?? 0) - offset)),
                ("tasks_total", L(t, "total") ?? 0),
                ("tasks_done", L(t, "done") ?? 0),
                ("n_tickets", N(n)),
                ("tickets_net_kg", D(n, "kg") ?? 0));
        }

        Row GetCaseRow(long id) => One(_lab, "SELECT * FROM LAB_CASE WHERE id = ?", id) ?? throw NotFound("ไม่พบเคส");

        // Reasons are optional (user decision 26/10): stored in LAB_AUDIT when given, never required
        string? OptReason() => Truthy((JStr(BGet("reason")) ?? "").Trim());

        // ── bottles (receiving) ─────────────────────────────────────────────
        Row GetBottles()
        {
            var date = _ctx.Query.GetValueOrDefault("date");
            if (string.IsNullOrEmpty(date)) throw Bad("date is required");
            var trips = WdataByDate(date);
            var tickets = trips.Select(t => (string?)t["ticket1"]).ToList();
            var sidecar = SidecarByTickets(tickets);
            var bottles = new Dictionary<string, Row>();
            if (tickets.Count > 0)
                foreach (var b in All(_lab, $"SELECT * FROM LAB_BOTTLE WHERE ticket1 IN ({Qs(tickets.Count)})", tickets.Cast<object?>().ToArray()))
                    bottles[S(b, "ticket1")!] = b;
            var comps = All(_lab, $"SELECT * FROM LAB_COMPOSITE WHERE sample_date = ? AND {LIVE_COMP} ORDER BY seq", date).Select(CompositeSummary).ToList();

            var order = new List<string>();
            var groups = new Dictionary<string, Row>();
            foreach (var t in trips)
            {
                var key = $"{t["chemical"]}|{t["company"]}";
                if (!groups.TryGetValue(key, out var g))
                {
                    g = new Row
                    {
                        ["chemical"] = t["chemical"], ["company"] = t["company"], ["company_name"] = t["company_name"],
                        ["expected"] = 0L, ["received"] = 0L, ["not_received"] = 0L, ["pending"] = 0L, ["unmixed"] = 0L,
                        ["composites"] = comps.Where(c => S(c, "chemical") == (string?)t["chemical"] && S(c, "company") == (string?)t["company"]).ToList(),
                        ["rows"] = new List<Row>(),
                    };
                    groups[key] = g;
                    order.Add(key);
                }
                var ticket = (string)t["ticket1"]!;
                bottles.TryGetValue(ticket, out var b);
                var inComps = ((List<Row>)g["composites"]!).Where(c => ((List<string>)c["tickets"]!).Contains(ticket)).ToList();
                g["expected"] = (long)g["expected"]! + 1;
                if (b == null) g["pending"] = (long)g["pending"]! + 1;
                else if (S(b, "status") == "received")
                {
                    g["received"] = (long)g["received"]! + 1;
                    if (inComps.Count == 0) g["unmixed"] = (long)g["unmixed"]! + 1;
                }
                else g["not_received"] = (long)g["not_received"]! + 1;
                ((List<Row>)g["rows"]!).Add(With(t,
                    ("sidecar", sidecar.GetValueOrDefault(ticket)),
                    ("bottle", b != null ? With(b,
                        ("composite_ids", inComps.Select(c => c["id"]).ToList()),
                        ("composite_seqs", inComps.Select(c => c["seq"]).ToList()),
                        ("locked", inComps.Any(CompositeLocked))) : null)));
            }
            return new Row { ["date"] = date, ["groups"] = order.Select(k => groups[k]).ToList() };
        }

        // Receiving only — mixing is a separate step. A bottle in a composite with a final result is locked; one that is
        // mixed but not analysed yet is taken out of its composites when marked not received.
        Row PutBottles()
        {
            var items = BGet("items");
            var reason = Truthy(JStr(BGet("reason")));
            if (items is not { ValueKind: JsonValueKind.Array } arr || arr.GetArrayLength() == 0)
                throw Bad("items must be a non-empty array");
            var list = arr.EnumerateArray().ToList();
            var trips = WdataByTickets(list.Select(i => JStr(BGet(i, "ticket1"))));
            long saved = 0;
            foreach (var it in list)
            {
                var ticket1 = JStr(BGet(it, "ticket1"));
                var status = JStr(BGet(it, "status"));
                if (status != "received" && status != "not_received") throw Bad($"status ไม่ถูกต้อง ({ticket1})");
                if (ticket1 == null || !trips.TryGetValue(ticket1, out var trip)) throw Bad($"ไม่พบ TICKET1 {ticket1} ใน WDATA");
                var before = One(_lab, "SELECT * FROM LAB_BOTTLE WHERE ticket1 = ?", ticket1);
                var remark = Truthy(JStr(BGet(it, "remark")));
                if (before != null && S(before, "status") == status && S(before, "remark") == remark) continue;
                var comps = CompositesOfTicket(ticket1);
                var finalComp = comps.FirstOrDefault(CompositeLocked);
                if (finalComp != null)
                    throw Conflict($"ขวด {ticket1} อยู่ในขวดผสมใบที่ {L(finalComp, "seq")} ที่เลือกผล final แล้ว — ย้อนผล final ก่อนจึงแก้ได้");
                var detach = status == "not_received" ? comps : new List<Row>();
                var analysed = detach.FirstOrDefault(c => AttemptCount(L(c, "id")!.Value) > 0);
                if (analysed != null)
                    throw Conflict($"ขวด {ticket1} ถูกผสมในใบที่ {L(analysed, "seq")} และมีผลวิเคราะห์แล้ว — ลบผลวิเคราะห์หรือลบใบผสมก่อน");

                if (before != null)
                {
                    Run(_lab, "UPDATE LAB_BOTTLE SET status = ?, remark = ?, updated_by = ?, updated_at = ? WHERE ticket1 = ?",
                        status, remark, _ctx.Actor, _ctx.Ts, ticket1);
                }
                else
                {
                    Run(_lab, "INSERT INTO LAB_BOTTLE (ticket1, dayin, chemical, company, status, remark, received_by, received_at, updated_by, updated_at) " +
                              "VALUES (?,?,?,?,?,?,?,?,?,?)",
                        ticket1, trip["dayin"], trip["chemical"], trip["company"], status, remark,
                        _ctx.Actor, _ctx.Ts, _ctx.Actor, _ctx.Ts);
                }
                foreach (var c in detach)
                {
                    Run(_lab, "DELETE FROM LAB_COMPOSITE_BOTTLE WHERE composite_id = ? AND ticket1 = ?", c["id"], ticket1);
                    Audit("composite", c["id"]!, "detach", new Row { ["ticket1"] = ticket1 }, null, reason ?? "ขวดไม่ได้รับ");
                }
                foreach (var c in comps) RecountComposite(L(c, "id")!.Value);
                var after = One(_lab, "SELECT * FROM LAB_BOTTLE WHERE ticket1 = ?", ticket1);
                Audit("bottle", ticket1, before != null ? "update" : "create", before, after, reason);
                saved++;
            }
            return new Row { ["saved"] = saved };
        }

        // ── composites (mixing) ─────────────────────────────────────────────
        Row ListComposites()
        {
            var sql = $"SELECT * FROM LAB_COMPOSITE WHERE {LIVE_COMP}";
            var p = new List<object?>();
            if (_ctx.Query.GetValueOrDefault("date") is { Length: > 0 } date) { sql += " AND sample_date = ?"; p.Add(date); }
            if (_ctx.Query.GetValueOrDefault("from") is { Length: > 0 } from) { sql += " AND sample_date >= ?"; p.Add(from); }
            if (_ctx.Query.GetValueOrDefault("to") is { Length: > 0 } to) { sql += " AND sample_date <= ?"; p.Add(to); }
            if (_ctx.Query.GetValueOrDefault("chemical") is { Length: > 0 } chem) { sql += " AND chemical = ?"; p.Add(chem); }
            if (_ctx.Query.GetValueOrDefault("company") is { Length: > 0 } co) { sql += " AND company = ?"; p.Add(co); }
            if (_ctx.Query.GetValueOrDefault("open") == "1") sql += " AND final_attempt_id IS NULL";
            sql += " ORDER BY sample_date DESC, chemical, company, seq";
            return new Row { ["composites"] = All(_lab, sql, p.ToArray()).Select(CompositeSummary).ToList() };
        }

        Row GetComposite(long id)
        {
            var c = One(_lab, "SELECT * FROM LAB_COMPOSITE WHERE id = ?", id) ?? throw NotFound("ไม่พบขวดผสม");
            var tickets = CompositeTickets(id);
            var bottleRows = new Dictionary<string, Row>();
            if (tickets.Count > 0)
                foreach (var b in All(_lab, $"SELECT * FROM LAB_BOTTLE WHERE ticket1 IN ({Qs(tickets.Count)})", tickets.Cast<object?>().ToArray()))
                    bottleRows[S(b, "ticket1")!] = b;
            var trips = WdataByTickets(tickets);
            var ac = ActiveCase(id);
            var comp = CompositeSummary(c);
            foreach (var kv in c) comp[kv.Key] = kv.Value;
            comp["company_name"] = CompanyName(S(c, "company"));
            comp["tickets"] = tickets;
            comp["locked"] = CompositeLocked(c);
            comp["memo_doc_no"] = MemoDocNo(L(c, "memo_id"));
            comp["deleted"] = S(c, "deleted_at") != null;
            return new Row
            {
                ["composite"] = comp,
                ["bottles"] = tickets.Select(t => With(bottleRows.TryGetValue(t, out var b) ? b : new Row { ["ticket1"] = t },
                    ("trip", trips.GetValueOrDefault(t)))).ToList(),
                ["attempts"] = LiveAttempts(id),
                ["ext_sends"] = All(_lab, "SELECT * FROM LAB_EXT_SEND WHERE composite_id = ? ORDER BY id", id),
                ["case"] = ac != null ? CaseSummary(ac) : null,
            };
        }

        // tickets must be received bottles of the composite's own group
        List<string> CheckMixTickets(JsonElement? tickets, string? date, string? chemical, string? company)
        {
            var list = JStrList(tickets);
            if (list == null || list.Count == 0) throw Bad("เลือกขวดอย่างน้อย 1 ขวด");
            var uniq = list.Distinct().ToList();
            var byT = All(_lab, $"SELECT * FROM LAB_BOTTLE WHERE ticket1 IN ({Qs(uniq.Count)})", uniq.Cast<object?>().ToArray())
                .ToDictionary(r => S(r, "ticket1")!);
            foreach (var t in uniq)
            {
                if (!byT.TryGetValue(t, out var b) || S(b, "status") != "received") throw Bad($"ขวด {t} ยังไม่ได้บันทึกรับ");
                if (S(b, "dayin") != date || S(b, "chemical") != chemical || S(b, "company") != company)
                    throw Bad($"ขวด {t} ไม่ได้อยู่ในตัวอย่างวัน/สาร/บริษัทเดียวกัน");
            }
            uniq.Sort(StringComparer.Ordinal);
            return uniq;
        }

        Row CreateComposite()
        {
            var date = JStr(BGet("date"));
            var chemical = JStr(BGet("chemical"));
            var company = JStr(BGet("company"));
            if (string.IsNullOrEmpty(date) || string.IsNullOrEmpty(chemical) || string.IsNullOrEmpty(company))
                throw Bad("date, chemical, company are required");
            var list = CheckMixTickets(BGet("tickets"), date, chemical, company);
            var note = Truthy(JStr(BGet("note")));
            var seq = N(One(_lab, "SELECT COALESCE(MAX(seq),0)+1 n FROM LAB_COMPOSITE WHERE sample_date = ? AND chemical = ? AND company = ?", date, chemical, company)!);
            var id = Run(_lab, "INSERT INTO LAB_COMPOSITE (sample_date, chemical, company, seq, n_bottles, note, created_by, created_at) VALUES (?,?,?,?,?,?,?,?)",
                date, chemical, company, seq, (long)list.Count, note, _ctx.Actor, _ctx.Ts);
            foreach (var t in list) Run(_lab, "INSERT INTO LAB_COMPOSITE_BOTTLE (composite_id, ticket1) VALUES (?,?)", id, t);
            Audit("composite", id, "create", null, new Row
            {
                ["date"] = date, ["chemical"] = chemical, ["company"] = company, ["seq"] = seq, ["tickets"] = list, ["note"] = note,
            });
            return GetComposite(id);
        }

        // Edit the bottle list / note. Bottles can change only while the composite has no analysis result.
        Row UpdateComposite(long id)
        {
            var c = LiveComposite(id);
            if (L(c, "memo_id") is > 0) throw Conflict("ขวดผสมนี้ออก สคบ-14 แล้ว — ยกเลิก สคบ-14 ก่อน");
            if (CompositeLocked(c)) throw Conflict("เลือกผล final แล้ว — ย้อนผล final ก่อนจึงแก้ใบผสมได้");
            var reason = OptReason();
            var beforeTickets = CompositeTickets(id);
            var tickets = beforeTickets;
            if (BGet("tickets") is { } tj)
            {
                tickets = CheckMixTickets(tj, S(c, "sample_date"), S(c, "chemical"), S(c, "company"));
                if (!tickets.SequenceEqual(beforeTickets) && AttemptCount(id) > 0)
                    throw Conflict("ใบผสมนี้มีผลวิเคราะห์แล้ว — เปลี่ยนขวดไม่ได้ (สร้างใบผสมใหม่ หรือลบผลวิเคราะห์ก่อน)");
            }
            var note = BGet("note") is { } nj ? Truthy(JStr(nj)) : S(c, "note");
            Run(_lab, "DELETE FROM LAB_COMPOSITE_BOTTLE WHERE composite_id = ?", id);
            foreach (var t in tickets) Run(_lab, "INSERT INTO LAB_COMPOSITE_BOTTLE (composite_id, ticket1) VALUES (?,?)", id, t);
            Run(_lab, "UPDATE LAB_COMPOSITE SET note = ?, updated_by = ?, updated_at = ? WHERE id = ?", note, _ctx.Actor, _ctx.Ts, id);
            RecountComposite(id);
            Audit("composite", id, "update",
                new Row { ["tickets"] = beforeTickets, ["note"] = c["note"] },
                new Row { ["tickets"] = tickets, ["note"] = note }, reason);
            return GetComposite(id);
        }

        Row DeleteComposite(long id)
        {
            var c = LiveComposite(id);
            if (L(c, "memo_id") is > 0) throw Conflict("ขวดผสมนี้ออก สคบ-14 แล้ว — ยกเลิก สคบ-14 ก่อน");
            if (CompositeLocked(c)) throw Conflict("เลือกผล final แล้ว — ย้อนผล final ก่อนจึงลบใบผสมได้");
            var reason = OptReason();
            Run(_lab, "UPDATE LAB_COMPOSITE SET deleted_by = ?, deleted_at = ?, delete_reason = ? WHERE id = ?", _ctx.Actor, _ctx.Ts, reason, id);
            Run(_lab, "UPDATE LAB_EXT_SEND SET status = 'cancelled', cancelled_by = ?, cancelled_at = ?, cancel_reason = ? WHERE composite_id = ? AND status = 'sent'",
                _ctx.Actor, _ctx.Ts, reason, id);
            Audit("composite", id, "delete", new Row { ["seq"] = c["seq"], ["tickets"] = CompositeTickets(id), ["attempts"] = AttemptCount(id) }, null, reason);
            return new Row { ["deleted"] = id };
        }

        // ── attempts ────────────────────────────────────────────────────────
        long InsertAttempt(long id, string testSource, string? extLab)
        {
            var verdict = JStr(BGet("verdict"));
            var no = NextAttemptNo(id);
            var attemptId = Run(_lab,
                "INSERT INTO LAB_ATTEMPT (composite_id, attempt_no, test_source, ext_lab, ext_report_no, attachment_ref, temp_c_rd, " +
                "values_json, param_verdict_json, verdict, key_param, key_value, key_min, remark, tested_by, tested_at) " +
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                id, no, testSource, extLab, Truthy(JStr(BGet("ext_report_no"))), Truthy(JStr(BGet("attachment_ref"))),
                JScalar(BGet("temp_c_rd")),
                JObjText(BGet("values")), JObjText(BGet("param_verdicts")), verdict,
                Truthy(JStr(BGet("key_param"))), JScalar(BGet("key_value")), JScalar(BGet("key_min")),
                Truthy(JStr(BGet("remark"))), _ctx.Actor, _ctx.Ts);
            Run(_lab, "UPDATE LAB_COMPOSITE SET test_source = ? WHERE id = ?", testSource, id);
            Audit("attempt", attemptId, "create", null, new Row
            {
                ["composite_id"] = id, ["attempt_no"] = no, ["test_source"] = testSource, ["verdict"] = verdict, ["values"] = ParseJson(JObjText(BGet("values"))),
            });
            return attemptId;
        }

        Row AddAttempt(long id)
        {
            var c = LiveComposite(id);
            if (L(c, "memo_id") is > 0) throw Conflict("ขวดผสมนี้ออกบันทึกข้อความ สคบ-14 แล้ว");
            var testSource = JStr(BGet("test_source"));
            if (testSource is not ("inhouse" or "external_lab")) throw Bad("test_source ไม่ถูกต้อง");
            if (JStr(BGet("verdict")) is not ("pass" or "fail")) throw Bad("verdict ต้องเป็น pass หรือ fail");
            InsertAttempt(id, testSource, Truthy(JStr(BGet("ext_lab"))));
            return GetComposite(id);
        }

        // attempts can be corrected / deleted until a สคบ-14 is issued — except the one chosen as final
        Row EditableAttempt(long id, long aid)
        {
            var c = LiveComposite(id);
            if (L(c, "memo_id") is > 0) throw Conflict("ขวดผสมนี้ออกบันทึกข้อความ สคบ-14 แล้ว — ยกเลิก สคบ-14 ก่อน");
            var a = One(_lab, $"SELECT * FROM LAB_ATTEMPT WHERE id = ? AND composite_id = ? AND {LIVE_ATTEMPT}", aid, id)
                ?? throw NotFound("ไม่พบผลวิเคราะห์ครั้งนี้");
            if (L(c, "final_attempt_id") == L(a, "id")) throw Conflict("ผลครั้งนี้ถูกใช้เป็นผล final — เปลี่ยนผล final หรือย้อนผล final ก่อน");
            return a;
        }

        void SyncTestSource(long id)
        {
            var latest = One(_lab, $"SELECT test_source FROM LAB_ATTEMPT WHERE composite_id = ? AND {LIVE_ATTEMPT} ORDER BY attempt_no DESC LIMIT 1", id);
            Run(_lab, "UPDATE LAB_COMPOSITE SET test_source = ? WHERE id = ?", S(latest, "test_source"), id);
        }

        Row EditAttempt(long id, long aid)
        {
            var before = EditableAttempt(id, aid);
            var reason = OptReason();
            var testSource = JStr(BGet("test_source"));
            if (testSource is not ("inhouse" or "external_lab" or "supplier_coa")) throw Bad("test_source ไม่ถูกต้อง");
            var verdict = JStr(BGet("verdict"));
            if (verdict is not ("pass" or "fail")) throw Bad("verdict ต้องเป็น pass หรือ fail");
            Run(_lab,
                "UPDATE LAB_ATTEMPT SET test_source = ?, ext_lab = ?, ext_report_no = ?, attachment_ref = ?, temp_c_rd = ?, " +
                "values_json = ?, param_verdict_json = ?, verdict = ?, key_param = ?, key_value = ?, key_min = ?, remark = ?, " +
                "updated_by = ?, updated_at = ? WHERE id = ?",
                testSource, Truthy(JStr(BGet("ext_lab"))), Truthy(JStr(BGet("ext_report_no"))), Truthy(JStr(BGet("attachment_ref"))),
                JScalar(BGet("temp_c_rd")),
                JObjText(BGet("values")), JObjText(BGet("param_verdicts")), verdict,
                Truthy(JStr(BGet("key_param"))), JScalar(BGet("key_value")), JScalar(BGet("key_min")),
                Truthy(JStr(BGet("remark"))), _ctx.Actor, _ctx.Ts, aid);
            SyncTestSource(id);
            Audit("attempt", aid, "update",
                new Row { ["test_source"] = before["test_source"], ["values"] = ParseJson(S(before, "values_json")), ["verdict"] = before["verdict"], ["remark"] = before["remark"] },
                new Row { ["test_source"] = testSource, ["values"] = ParseJson(JObjText(BGet("values"))), ["verdict"] = verdict, ["remark"] = Truthy(JStr(BGet("remark"))) },
                reason);
            return GetComposite(id);
        }

        Row DeleteAttempt(long id, long aid)
        {
            var a = EditableAttempt(id, aid);
            var reason = OptReason();
            Run(_lab, "UPDATE LAB_ATTEMPT SET deleted_by = ?, deleted_at = ?, delete_reason = ? WHERE id = ?", _ctx.Actor, _ctx.Ts, reason, aid);
            SyncTestSource(id);
            Audit("attempt", aid, "delete",
                new Row { ["attempt_no"] = a["attempt_no"], ["values"] = ParseJson(S(a, "values_json")), ["verdict"] = a["verdict"] }, null, reason);
            return GetComposite(id);
        }

        // ── final (per composite) + case ────────────────────────────────────
        // case_scope: composite = trips mixed into this composite (default) · day = every trip of the day/company ·
        // custom = case_tickets (any trips of that day/company)
        List<Row> CaseTrips(Row c, string scope, JsonElement? picked)
        {
            var day = WdataOfGroup(S(c, "sample_date"), S(c, "chemical"), S(c, "company"));
            switch (scope)
            {
                case "day": return day;
                case "composite":
                    var mine = CompositeTickets(L(c, "id")!.Value).ToHashSet();
                    return day.Where(t => mine.Contains((string)t["ticket1"]!)).ToList();
                case "custom":
                    var list = JStrList(picked);
                    if (list == null || list.Count == 0) throw Bad("เลือกเที่ยวรถที่จะชดเชยอย่างน้อย 1 เที่ยว");
                    var set = list.ToHashSet();
                    var outp = day.Where(t => set.Contains((string)t["ticket1"]!)).ToList();
                    if (outp.Count != set.Count) throw Bad("มีเที่ยวรถที่ไม่ได้อยู่ในวัน/บริษัทของตัวอย่างนี้");
                    return outp;
                default: throw Bad("case_scope ต้องเป็น composite, day หรือ custom");
            }
        }

        Row SetFinal(long id)
        {
            var c = LiveComposite(id);
            if (L(c, "memo_id") is > 0) throw Conflict("ขวดผสมนี้ออกบันทึกข้อความ สคบ-14 แล้ว — เปลี่ยนผลไม่ได้");
            var attemptId = JLong(BGet("attempt_id"));
            var a = attemptId.HasValue ? One(_lab, $"SELECT * FROM LAB_ATTEMPT WHERE id = ? AND composite_id = ? AND {LIVE_ATTEMPT}", attemptId.Value, id) : null;
            if (a == null) throw Bad("attempt_id ไม่ถูกต้อง");
            var aId = L(a, "id")!.Value;
            var prevFinal = L(c, "final_attempt_id");
            if (prevFinal == aId) throw Conflict("ผลครั้งนี้เป็นผล final อยู่แล้ว");
            var reason = OptReason();
            var prevCase = ActiveCase(id);
            var prevCaseId = L(prevCase, "id");
            if (prevCaseId.HasValue && OffsetSum(prevCaseId.Value) > 0)
                throw Conflict($"เคส #{prevCaseId} มีการตัดยอดชดเชยอยู่ — ให้ Operator ยกเลิกการตัดยอดก่อนจึงเปลี่ยนผล final ได้");
            var aVerdict = S(a, "verdict");
            var scope = JStr(BGet("case_scope")) ?? "composite";
            var trips = aVerdict == "fail" ? CaseTrips(c, scope, BGet("case_tickets")) : new List<Row>();
            if (aVerdict == "fail" && trips.Count == 0) throw Bad("ไม่มีเที่ยวรถให้ชดเชย");

            if (prevCaseId.HasValue)
            {
                Run(_lab, "UPDATE LAB_CASE SET status = 'cancelled', cancel_reason = ?, closed_at = ? WHERE id = ?", reason, _ctx.Ts, prevCaseId.Value);
                Audit("case", prevCaseId.Value, "cancel", new Row { ["status"] = prevCase!["status"] }, new Row { ["status"] = "cancelled", ["by"] = "change_final" }, reason);
            }
            Run(_lab, "UPDATE LAB_COMPOSITE SET final_attempt_id = ?, verdict = ?, finalized_by = ?, finalized_at = ? WHERE id = ?",
                aId, aVerdict, _ctx.Actor, _ctx.Ts, id);
            Audit("composite", id, "final",
                new Row { ["final_attempt_id"] = prevFinal, ["verdict"] = c["verdict"], ["finalized_by"] = c["finalized_by"] },
                new Row { ["final_attempt_id"] = aId, ["verdict"] = aVerdict, ["finalized_by"] = _ctx.Actor }, reason);

            Row? newCase = null;
            if (aVerdict == "fail")
            {
                // a trip is compensated by at most one live case (overlapping composites must not double-count)
                var tids = trips.Select(t => (object?)t["ticket1"]).ToArray();
                var taken = All(_lab, "SELECT ct.ticket1, ct.case_id FROM LAB_CASE_TICKET ct JOIN LAB_CASE k ON k.id = ct.case_id " +
                                      $"WHERE k.status != 'cancelled' AND ct.ticket1 IN ({Qs(tids.Length)})", tids);
                if (taken.Count > 0)
                    throw Conflict($"เที่ยวรถ {string.Join(", ", taken.Select(x => $"{S(x, "ticket1")} (เคส #{L(x, "case_id")})"))} อยู่ในเคสชดเชยอื่นแล้ว — เลือกเที่ยวอื่น");
                double NetOf(Row t) => t["net_kg"] as double? ?? 0;
                var totalNet = trips.Sum(NetOf);
                var pv = ParseJson(S(a, "param_verdict_json"));
                var keyParam = S(a, "key_param");
                var keyValue = D(a, "key_value");
                var keyMin = D(a, "key_min");
                double suggested = 0;
                if (!string.IsNullOrEmpty(keyParam) && JStr(BGet(pv, keyParam)) == "fail" && keyValue.HasValue && keyMin is { } km && km != 0)
                    suggested = JsRound(totalNet * Math.Max(0, 1 - keyValue.Value / km));
                var caseId = Run(_lab,
                    "INSERT INTO LAB_CASE (composite_id, chemical, company, suggested_kg, target_kg, status, scope, opened_by, opened_at) VALUES (?,?,?,?,?, 'open', ?, ?, ?)",
                    id, c["chemical"], c["company"], suggested, suggested, scope, _ctx.Actor, _ctx.Ts);
                foreach (var t in trips)
                    Run(_lab, "INSERT INTO LAB_CASE_TICKET (case_id, ticket1, net_kg) VALUES (?,?,?)", caseId, t["ticket1"], t["net_kg"]);
                if (BGet("task_template") is { ValueKind: JsonValueKind.Array } tpl)
                {
                    long seq = 0;
                    foreach (var t in tpl.EnumerateArray())
                    {
                        seq++;
                        Run(_lab, "INSERT INTO LAB_CASE_TASK (case_id, seq, title, source, auto_key) VALUES (?,?,?, 'template', ?)",
                            caseId, seq, JStr(BGet(t, "title")) ?? "", Truthy(JStr(BGet(t, "auto_key"))));
                    }
                }
                Audit("case", caseId, "open", null, new Row
                {
                    ["composite_id"] = id, ["scope"] = scope, ["tickets"] = trips.Select(t => t["ticket1"]).ToList(),
                    ["suggested_kg"] = suggested, ["total_net_kg"] = totalNet,
                });
                SyncCaseState(caseId);
                newCase = CaseSummary(GetCaseRow(caseId));
            }
            return With(GetComposite(id), ("opened_case", newCase), ("cancelled_case_id", prevCaseId));
        }

        // Undo the final result → back to "analysing". The open/closed case goes with it (cancelled),
        // unless offsets are still applied — the operator must void them first.
        Row UnsetFinal(long id)
        {
            var c = LiveComposite(id);
            if (L(c, "memo_id") is > 0) throw Conflict("ขวดผสมนี้ออกบันทึกข้อความ สคบ-14 แล้ว — ยกเลิก สคบ-14 ก่อน");
            if (!CompositeLocked(c)) throw Conflict("ยังไม่ได้เลือกผล final");
            var ac = ActiveCase(id);
            var acId = L(ac, "id");
            if (acId.HasValue && OffsetSum(acId.Value) > 0) throw Conflict($"เคส #{acId} มีการตัดยอดชดเชยอยู่ — ให้ Operator ยกเลิกการตัดยอดก่อน");
            var reason = OptReason();
            if (acId.HasValue)
            {
                Run(_lab, "UPDATE LAB_CASE SET status = 'cancelled', cancel_reason = ?, closed_at = ? WHERE id = ?", reason, _ctx.Ts, acId.Value);
                Audit("case", acId.Value, "cancel", new Row { ["status"] = ac!["status"] }, new Row { ["status"] = "cancelled", ["by"] = "unset_final" }, reason);
            }
            Run(_lab, "UPDATE LAB_COMPOSITE SET final_attempt_id = NULL, verdict = 'pending', finalized_by = NULL, finalized_at = NULL WHERE id = ?", id);
            Audit("composite", id, "unfinal",
                new Row { ["final_attempt_id"] = c["final_attempt_id"], ["verdict"] = c["verdict"], ["finalized_by"] = c["finalized_by"], ["case_id"] = acId },
                new Row { ["final_attempt_id"] = null, ["verdict"] = "pending" }, reason);
            return With(GetComposite(id), ("cancelled_case_id", acId));
        }

        // ── external lab ────────────────────────────────────────────────────
        Row ExtSendRow(Row s)
        {
            var c = One(_lab, "SELECT * FROM LAB_COMPOSITE WHERE id = ?", s["composite_id"]);
            return With(s, ("composite", c != null ? With(CompositeSummary(c), ("deleted", S(c, "deleted_at") != null)) : null));
        }

        Row CreateExtSend(long id)
        {
            var c = LiveComposite(id);
            if (L(c, "memo_id") is > 0) throw Conflict("ขวดผสมนี้ออก สคบ-14 แล้ว");
            var lab = (JStr(BGet("lab_name")) ?? "").Trim();
            if (lab == "") throw Bad("ระบุชื่อห้องปฏิบัติการ");
            var sid = Run(_lab, "INSERT INTO LAB_EXT_SEND (composite_id, lab_name, note, status, sent_by, sent_at) VALUES (?,?,?, 'sent', ?, ?)",
                id, lab, Truthy(JStr(BGet("note"))), _ctx.Actor, _ctx.Ts);
            Audit("composite", id, "ext_send", null, new Row { ["ext_send_id"] = sid, ["lab_name"] = lab });
            return GetComposite(id);
        }

        Row ListExtSends()
        {
            var sql = "SELECT * FROM LAB_EXT_SEND WHERE 1=1";
            var p = new List<object?>();
            if (_ctx.Query.GetValueOrDefault("status") is { Length: > 0 } st) { sql += " AND status = ?"; p.Add(st); }
            if (_ctx.Query.GetValueOrDefault("from") is { Length: > 0 } from) { sql += " AND substr(sent_at,1,10) >= ?"; p.Add(from); }
            if (_ctx.Query.GetValueOrDefault("to") is { Length: > 0 } to) { sql += " AND substr(sent_at,1,10) <= ?"; p.Add(to); }
            sql += " ORDER BY sent_at DESC, id DESC";
            return new Row { ["sends"] = All(_lab, sql, p.ToArray()).Select(ExtSendRow).ToList() };
        }

        Row GetExtSendRow(long sid) => One(_lab, "SELECT * FROM LAB_EXT_SEND WHERE id = ?", sid) ?? throw NotFound("ไม่พบรายการส่ง Lab ภายนอก");
        Row GetExtSend(long sid) => new() { ["send"] = ExtSendRow(GetExtSendRow(sid)) };

        // result of an external lab → a new attempt (test_source external_lab) on the composite; proxy computed verdicts
        Row ExtResult(long sid)
        {
            var s = GetExtSendRow(sid);
            var status = S(s, "status");
            if (status != "sent") throw Conflict(status == "resulted" ? "บันทึกผลของรายการนี้แล้ว — แก้ไขได้ในแท็บผลวิเคราะห์" : "รายการนี้ถูกยกเลิกแล้ว");
            var c = LiveComposite(L(s, "composite_id")!.Value);
            if (L(c, "memo_id") is > 0) throw Conflict("ขวดผสมนี้ออก สคบ-14 แล้ว");
            if (JStr(BGet("verdict")) is not ("pass" or "fail")) throw Bad("verdict ต้องเป็น pass หรือ fail");
            var cid = L(c, "id")!.Value;
            var aid = InsertAttempt(cid, "external_lab", Truthy(JStr(BGet("ext_lab"))) ?? S(s, "lab_name"));
            Run(_lab, "UPDATE LAB_EXT_SEND SET status = 'resulted', attempt_id = ?, resulted_by = ?, resulted_at = ? WHERE id = ?", aid, _ctx.Actor, _ctx.Ts, sid);
            Audit("composite", cid, "ext_result", null, new Row { ["ext_send_id"] = sid, ["attempt_id"] = aid });
            return GetExtSend(sid);
        }

        Row CancelExtSend(long sid)
        {
            var s = GetExtSendRow(sid);
            if (S(s, "status") != "sent") throw Conflict("ยกเลิกได้เฉพาะรายการที่รอผล");
            var reason = OptReason();
            Run(_lab, "UPDATE LAB_EXT_SEND SET status = 'cancelled', cancelled_by = ?, cancelled_at = ?, cancel_reason = ? WHERE id = ?", _ctx.Actor, _ctx.Ts, reason, sid);
            Audit("composite", s["composite_id"]!, "ext_cancel", new Row { ["ext_send_id"] = sid, ["lab_name"] = s["lab_name"] }, null, reason);
            return GetExtSend(sid);
        }

        // ── offsets / memo voids ────────────────────────────────────────────
        Row VoidOffset(long id, long oid)
        {
            var c = GetCaseRow(id);
            var status = S(c, "status");
            if (status == "cancelled") throw Conflict("เคสถูกยกเลิกแล้ว");
            var o = One(_lab, "SELECT * FROM LAB_OFFSET WHERE id = ? AND case_id = ?", oid, id) ?? throw NotFound("ไม่พบรายการตัดยอด");
            if (S(o, "voided_at") != null) throw Conflict("รายการนี้ถูกยกเลิกแล้ว");
            var reason = OptReason();
            Run(_lab, "UPDATE LAB_OFFSET SET voided_by = ?, voided_at = ?, void_reason = ? WHERE id = ?", _ctx.Actor, _ctx.Ts, reason, oid);
            Audit("case", id, "offset_void", new Row { ["offset_id"] = oid, ["ticket1"] = o["ticket1"], ["offset_kg"] = o["offset_kg"] }, null, reason);
            if (status == "closed")
            {
                Run(_lab, "UPDATE LAB_CASE SET status = 'open', closed_at = NULL WHERE id = ?", id);
                Audit("case", id, "reopen", new Row { ["status"] = "closed" }, new Row { ["status"] = "open" }, reason);
            }
            SyncCaseState(id);
            return GetCase(id);
        }

        Row VoidMemo(long id)
        {
            var m = One(_lab, "SELECT * FROM LAB_MEMO WHERE id = ?", id) ?? throw NotFound("ไม่พบบันทึกข้อความ");
            if (S(m, "status") == "void") throw Conflict("บันทึกข้อความนี้ถูกยกเลิกแล้ว");
            var reason = OptReason();
            var comps = All(_lab, "SELECT id FROM LAB_COMPOSITE WHERE memo_id = ?", id).Select(r => r["id"]).ToList();
            Run(_lab, "UPDATE LAB_MEMO SET status = 'void', voided_by = ?, voided_at = ?, void_reason = ? WHERE id = ?", _ctx.Actor, _ctx.Ts, reason, id);
            Run(_lab, "UPDATE LAB_COMPOSITE SET memo_id = NULL WHERE memo_id = ?", id);
            Audit("memo", id, "void", new Row { ["status"] = m["status"], ["composites"] = comps }, new Row { ["status"] = "void" }, reason);
            return new Row { ["memo"] = One(_lab, "SELECT * FROM LAB_MEMO WHERE id = ?", id), ["rows"] = new List<Row>(), ["released"] = comps };
        }

        // Board: every (DAYIN, chemical, company) group of weighed trips in [from, to] + its composites
        Row Pipeline()
        {
            var from = _ctx.Query.GetValueOrDefault("from");
            var to = _ctx.Query.GetValueOrDefault("to");
            if (string.IsNullOrEmpty(from) || string.IsNullOrEmpty(to)) throw Bad("from, to are required");
            var trips = All(_chem, WDATA_SEL + " AND DAYIN BETWEEN ? AND ? ORDER BY DAYIN DESC, TICKET1", from, to).Select(WdataRow).ToList();
            var tickets = trips.Select(t => (object?)t["ticket1"]).ToArray();
            var bottles = new Dictionary<string, Row>();
            for (int i = 0; i < tickets.Length; i += 500)
            {
                var part = tickets.Skip(i).Take(500).ToArray();
                foreach (var b in All(_lab, $"SELECT * FROM LAB_BOTTLE WHERE ticket1 IN ({Qs(part.Length)})", part)) bottles[S(b, "ticket1")!] = b;
            }
            var comps = All(_lab, $"SELECT * FROM LAB_COMPOSITE WHERE sample_date BETWEEN ? AND ? AND {LIVE_COMP} ORDER BY seq", from, to)
                .Select(CompositeSummary).ToList();

            var order = new List<string>();
            var groups = new Dictionary<string, Row>();
            foreach (var t in trips)
            {
                var key = $"{t["dayin"]}|{t["chemical"]}|{t["company"]}";
                if (!groups.TryGetValue(key, out var g))
                {
                    g = new Row
                    {
                        ["date"] = t["dayin"], ["chemical"] = t["chemical"], ["company"] = t["company"], ["company_name"] = t["company_name"],
                        ["expected"] = 0L, ["received"] = 0L, ["not_received"] = 0L, ["pending"] = 0L, ["net_kg"] = 0.0, ["unmixed"] = 0L,
                        ["composites"] = comps.Where(c => S(c, "sample_date") == (string?)t["dayin"] && S(c, "chemical") == (string?)t["chemical"]
                                                          && S(c, "company") == (string?)t["company"]).ToList(),
                    };
                    groups[key] = g;
                    order.Add(key);
                }
                var ticket = (string)t["ticket1"]!;
                bottles.TryGetValue(ticket, out var b);
                g["expected"] = (long)g["expected"]! + 1;
                g["net_kg"] = (double)g["net_kg"]! + (t["net_kg"] as double? ?? 0);
                if (b == null) g["pending"] = (long)g["pending"]! + 1;
                else if (S(b, "status") == "received")
                {
                    g["received"] = (long)g["received"]! + 1;
                    if (!((List<Row>)g["composites"]!).Any(c => ((List<string>)c["tickets"]!).Contains(ticket)))
                        g["unmixed"] = (long)g["unmixed"]! + 1;
                }
                else g["not_received"] = (long)g["not_received"]! + 1;
            }
            return new Row { ["from"] = from, ["to"] = to, ["groups"] = order.Select(k => groups[k]).ToList() };
        }

        // ── cases ───────────────────────────────────────────────────────────
        Row ListCases()
        {
            var sql = "SELECT * FROM LAB_CASE WHERE 1=1";
            var p = new List<object?>();
            if (_ctx.Query.GetValueOrDefault("status") is { Length: > 0 } st) { sql += " AND status = ?"; p.Add(st); }
            if (_ctx.Query.GetValueOrDefault("chemical") is { Length: > 0 } ch) { sql += " AND chemical = ?"; p.Add(ch); }
            if (_ctx.Query.GetValueOrDefault("company") is { Length: > 0 } co) { sql += " AND company = ?"; p.Add(co); }
            sql += " ORDER BY id DESC";
            return new Row { ["cases"] = All(_lab, sql, p.ToArray()).Select(CaseSummary).ToList() };
        }

        Row GetCase(long id)
        {
            var c = GetCaseRow(id);
            var tickets = All(_lab, "SELECT * FROM LAB_CASE_TICKET WHERE case_id = ?", id);
            var tIds = tickets.Select(t => S(t, "ticket1")).ToList();
            var trips = WdataByTickets(tIds);
            var sidecar = SidecarByTickets(tIds);
            var offsets = All(_lab, "SELECT * FROM LAB_OFFSET WHERE case_id = ? ORDER BY id", id);
            var offTrips = WdataByTickets(offsets.Select(o => S(o, "ticket1")));
            var comp = One(_lab, "SELECT * FROM LAB_COMPOSITE WHERE id = ?", c["composite_id"]);
            var finalId = L(comp, "final_attempt_id");
            var finalAttempt = finalId is > 0 ? ParseAttempt(One(_lab, "SELECT * FROM LAB_ATTEMPT WHERE id = ?", finalId.Value)) : null;
            return new Row
            {
                ["case"] = CaseSummary(c),
                ["composite"] = comp != null ? With(comp, ("company_name", CompanyName(S(comp, "company"))), ("tickets", CompositeTickets(L(comp, "id")!.Value))) : null,
                ["final_attempt"] = finalAttempt,
                ["tickets"] = tickets.Select(t => With(t,
                    ("trip", trips.GetValueOrDefault(S(t, "ticket1")!)),
                    ("sidecar", sidecar.GetValueOrDefault(S(t, "ticket1")!)))).ToList(),
                ["tasks"] = All(_lab, "SELECT * FROM LAB_CASE_TASK WHERE case_id = ? ORDER BY seq", id),
                ["offsets"] = offsets.Select(o => With(o, ("trip", offTrips.GetValueOrDefault(S(o, "ticket1")!)))).ToList(),
                ["audit"] = All(_lab, "SELECT * FROM LAB_AUDIT WHERE entity = 'case' AND entity_id = ? ORDER BY id", id.ToString()),
            };
        }

        Row PatchCase(long id)
        {
            var c = GetCaseRow(id);
            var status = S(c, "status");
            if (BGet("car_key") is { } ck)
            {
                var carKey = JStr(ck);
                Run(_lab, "UPDATE LAB_CASE SET car_key = ? WHERE id = ?", carKey, id);
                Audit("case", id, "car_link", new Row { ["car_key"] = c["car_key"] }, new Row { ["car_key"] = carKey });
            }
            if (JStr(BGet("action")) == "cancel")
            {
                if (status != "open") throw Conflict("ยกเลิกได้เฉพาะเคสที่เปิดอยู่");
                if (OffsetSum(id) > 0) throw Conflict("เคสนี้มีการตัดยอดชดเชยแล้ว — ยกเลิกไม่ได้");
                var reason = Truthy(JStr(BGet("reason")));
                Run(_lab, "UPDATE LAB_CASE SET status = 'cancelled', cancel_reason = ?, closed_at = ? WHERE id = ?", reason, _ctx.Ts, id);
                Audit("case", id, "cancel", new Row { ["status"] = status }, new Row { ["status"] = "cancelled" }, reason);
            }
            if (BGet("target_kg") is { } tk)
            {
                if (status != "open") throw Conflict("แก้ปริมาณได้เฉพาะเคสที่เปิดอยู่");
                var t = JsNumber(tk);
                if (!(t >= 0)) throw Bad("target_kg ต้อง ≥ 0");
                if (t < OffsetSum(id)) throw Bad("target_kg ต่ำกว่ายอดที่ตัดชดเชยไปแล้ว");
                var overrideReason = Truthy(JStr(BGet("override_reason")));
                Run(_lab, "UPDATE LAB_CASE SET target_kg = ?, override_reason = ? WHERE id = ?", t, overrideReason, id);
                Audit("case", id, "target", new Row { ["target_kg"] = c["target_kg"] }, new Row { ["target_kg"] = t }, overrideReason);
                SyncCaseState(id);
            }
            return GetCase(id);
        }

        Row AddTask(long id)
        {
            var c = GetCaseRow(id);
            if (S(c, "status") != "open") throw Conflict("เพิ่มงานได้เฉพาะเคสที่เปิดอยู่");
            var title = (JStr(BGet("title")) ?? "").Trim();
            if (title == "") throw Bad("title is required");
            var seq = N(One(_lab, "SELECT COALESCE(MAX(seq),0)+1 n FROM LAB_CASE_TASK WHERE case_id = ?", id)!);
            var taskId = Run(_lab, "INSERT INTO LAB_CASE_TASK (case_id, seq, title, source) VALUES (?,?,?, 'manual')", id, seq, title);
            Audit("case", id, "task_add", null, new Row { ["task_id"] = taskId, ["title"] = title });
            return GetCase(id);
        }

        Row DoneTask(long id, long taskId)
        {
            var c = GetCaseRow(id);
            if (S(c, "status") != "open") throw Conflict("เคสนี้ไม่ได้เปิดอยู่");
            var t = One(_lab, "SELECT * FROM LAB_CASE_TASK WHERE id = ? AND case_id = ?", taskId, id) ?? throw NotFound("ไม่พบงาน");
            if (!string.IsNullOrEmpty(S(t, "auto_key"))) throw Conflict("งานนี้ระบบติ๊กเองเมื่อตัดยอดชดเชยครบ");
            if (S(t, "done_at") != null) throw Conflict("งานนี้เสร็จแล้ว");
            var remark = Truthy(JStr(BGet("remark")));
            Run(_lab, "UPDATE LAB_CASE_TASK SET done_by = ?, done_at = ?, remark = ? WHERE id = ?", _ctx.Actor, _ctx.Ts, remark, taskId);
            Audit("case", id, "task_done", null, new Row { ["task_id"] = taskId, ["title"] = t["title"], ["remark"] = remark });
            SyncCaseState(id);
            return GetCase(id);
        }

        // Candidates: same product + company, delivered after the failing sample date, not part of the case,
        // with un-offset net weight left. The operator settles the offset on the billing of these trips.
        (Row c, List<Row> candidates) Candidates(long id)
        {
            var c = GetCaseRow(id);
            var comp = One(_lab, "SELECT sample_date FROM LAB_COMPOSITE WHERE id = ?", c["composite_id"]);
            var own = All(_lab, "SELECT ticket1 FROM LAB_CASE_TICKET WHERE case_id = ?", id).Select(t => S(t, "ticket1")).ToHashSet();
            var product = CHEM_PRODUCT.GetValueOrDefault(S(c, "chemical") ?? "");
            var rows = All(_chem, WDATA_SEL + " AND PRODUCT = ? AND COMPANY = ? AND DAYIN > ? ORDER BY DAYIN, TMIN LIMIT 200",
                product, c["company"], S(comp, "sample_date")).Select(WdataRow);
            var candidates = rows
                .Where(r => !own.Contains((string?)r["ticket1"]))
                .Select(r =>
                {
                    var used = TicketOffsetSum((string)r["ticket1"]!);
                    var net = r["net_kg"] as double? ?? 0;
                    return With(r, ("offset_used_kg", used), ("available_kg", Round1(net - used)));
                })
                .Where(r => (double)r["available_kg"]! > 0)
                .ToList();
            return (c, candidates);
        }

        Row OffsetCandidates()
        {
            var raw = _ctx.Query.GetValueOrDefault("case_id");
            if (!long.TryParse(raw, out var id)) throw NotFound("ไม่พบเคส");
            var (c, candidates) = Candidates(id);
            return new Row { ["case"] = CaseSummary(c), ["candidates"] = candidates };
        }

        // Runs inside BEGIN IMMEDIATE (see Handle) → remaining/available checks can't race another writer (E-21)
        Row AddOffset(long id)
        {
            var c = GetCaseRow(id);
            if (S(c, "status") != "open") throw Conflict("ตัดยอดได้เฉพาะเคสที่เปิดอยู่");
            var ticket1 = JStr(BGet("ticket1"));
            var kg = JsNumber(BGet("offset_kg"));
            if (!(kg > 0)) throw Bad("offset_kg ต้องมากกว่า 0");
            var (_, candidates) = Candidates(id);
            var cand = candidates.FirstOrDefault(x => (string?)x["ticket1"] == ticket1)
                ?? throw Bad("TICKET1 นี้ไม่อยู่ในรายการที่ตัดยอดได้ (บริษัท/สาร/วันที่ ไม่ตรง หรือถูกตัดครบแล้ว)");
            var remaining = (D(c, "target_kg") ?? 0) - OffsetSum(id);
            if (kg > remaining + 1e-9) throw Bad($"เกินยอดคงเหลือ ({Round1(remaining)} kg)");
            var available = (double)cand["available_kg"]!;
            if (kg > available + 1e-9) throw Bad($"เกินน้ำหนักสุทธิคงเหลือของเที่ยวนี้ ({available} kg)");
            var net = cand["net_kg"] as double? ?? 0;
            var used = (double)cand["offset_used_kg"]!;
            var offsetId = Run(_lab, "INSERT INTO LAB_OFFSET (case_id, ticket1, offset_kg, net_kg, remark, by_user, at) VALUES (?,?,?,?,?,?,?)",
                id, ticket1, kg, cand["net_kg"], Truthy(JStr(BGet("remark"))), _ctx.Actor, _ctx.Ts);
            Audit("case", id, "offset", null, new Row
            {
                ["offset_id"] = offsetId, ["ticket1"] = ticket1, ["offset_kg"] = kg, ["billable_kg"] = Round1(net - used - kg),
            });
            SyncCaseState(id);
            return GetCase(id);
        }

        // ── สคบ-14 ──────────────────────────────────────────────────────────
        List<Row> MemoRows(string? chemical, string? from, string? to, long? memoId)
        {
            var comps = memoId.HasValue
                ? All(_lab, "SELECT * FROM LAB_COMPOSITE WHERE memo_id = ? ORDER BY sample_date, company, seq", memoId.Value)
                : All(_lab, "SELECT * FROM LAB_COMPOSITE WHERE chemical = ? AND sample_date BETWEEN ? AND ? AND final_attempt_id IS NOT NULL " +
                            $"AND memo_id IS NULL AND {LIVE_COMP} ORDER BY sample_date, company, seq", chemical, from, to);
            return comps.Select(c => new Row
            {
                ["composite_id"] = c["id"], ["sample_date"] = c["sample_date"], ["company"] = c["company"],
                ["company_name"] = CompanyName(S(c, "company")),
                ["seq"] = c["seq"], ["n_bottles"] = c["n_bottles"], ["tickets"] = CompositeTickets(L(c, "id")!.Value), ["note"] = c["note"],
                ["verdict"] = c["verdict"], ["finalized_by"] = c["finalized_by"], ["finalized_at"] = c["finalized_at"],
                ["final_attempt"] = ParseAttempt(One(_lab, "SELECT * FROM LAB_ATTEMPT WHERE id = ?", c["final_attempt_id"])),
            }).ToList();
        }

        Row MemoPreview(string? chemical, string? from, string? to)
        {
            if (string.IsNullOrEmpty(chemical) || string.IsNullOrEmpty(from) || string.IsNullOrEmpty(to))
                throw Bad("chemical, from, to are required");
            var rows = MemoRows(chemical, from, to, null);
            var n = N(One(_lab, "SELECT COUNT(*) n FROM LAB_BOTTLE WHERE chemical = ? AND dayin BETWEEN ? AND ? AND status = 'received'", chemical, from, to)!);
            var pendingFinal = N(One(_lab, $"SELECT COUNT(*) n FROM LAB_COMPOSITE WHERE chemical = ? AND sample_date BETWEEN ? AND ? AND final_attempt_id IS NULL AND {LIVE_COMP}", chemical, from, to)!);
            return new Row
            {
                ["chemical"] = chemical, ["from"] = from, ["to"] = to,
                ["n_samples"] = n, ["m_analyzed"] = (long)rows.Count, ["pending_final"] = pendingFinal, ["rows"] = rows,
            };
        }

        // composite_ids (optional) = the composites the user ticked; default = every row of the preview
        Row CreateMemo()
        {
            var docNo = (JStr(BGet("doc_no")) ?? "").Trim();
            if (docNo == "") throw Bad("doc_no is required");
            if (One(_lab, "SELECT id FROM LAB_MEMO WHERE doc_no = ?", docNo) != null) throw Conflict($"เลขที่เอกสาร {docNo} ถูกใช้แล้ว");
            var chemical = JStr(BGet("chemical"));
            var from = JStr(BGet("from"));
            var to = JStr(BGet("to"));
            var p = MemoPreview(chemical, from, to);
            var rows = (List<Row>)p["rows"]!;
            if (BGet("composite_ids") is { ValueKind: JsonValueKind.Array } ids)
            {
                var want = ids.EnumerateArray().Select(x => JLong(x)).Where(x => x.HasValue).Select(x => x!.Value).ToHashSet();
                rows = rows.Where(r => want.Contains(L(r, "composite_id")!.Value)).ToList();
                if (rows.Count != want.Count) throw Bad("มีขวดผสมที่เลือกซึ่งไม่อยู่ในรายการ (ยังไม่มีผล final หรือออก สคบ-14 แล้ว)");
            }
            if (rows.Count == 0) throw Bad("ไม่มีผลวิเคราะห์ (final) ที่เลือก");
            var docDate = Truthy(JStr(BGet("doc_date"))) ?? (_ctx.Ts.Length >= 10 ? _ctx.Ts[..10] : _ctx.Ts);
            var id = Run(_lab,
                "INSERT INTO LAB_MEMO (doc_no, doc_date, chemical, period_from, period_to, n_samples, m_analyzed, addressee, spec_ref, conclusion, created_by, created_at) " +
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                docNo, docDate, chemical, from, to, p["n_samples"], (long)rows.Count,
                Truthy(JStr(BGet("addressee"))), Truthy(JStr(BGet("spec_ref"))), Truthy(JStr(BGet("conclusion"))), _ctx.Actor, _ctx.Ts);
            foreach (var row in rows) Run(_lab, "UPDATE LAB_COMPOSITE SET memo_id = ? WHERE id = ?", id, row["composite_id"]);
            Audit("memo", id, "create", null, new Row { ["doc_no"] = docNo, ["composites"] = rows.Select(x => x["composite_id"]).ToList() });
            return GetMemo(id);
        }

        Row ListMemos() => new() { ["memos"] = All(_lab, "SELECT * FROM LAB_MEMO ORDER BY id DESC") };

        Row GetMemo(long id)
        {
            var m = One(_lab, "SELECT * FROM LAB_MEMO WHERE id = ?", id) ?? throw NotFound("ไม่พบบันทึกข้อความ");
            return new Row { ["memo"] = m, ["rows"] = MemoRows(null, null, null, id) };
        }

        Row Trace(string ticket1)
        {
            var trip = WdataByTicket(ticket1);
            var bottle = One(_lab, "SELECT * FROM LAB_BOTTLE WHERE ticket1 = ?", ticket1);
            var comps = CompositesOfTicket(ticket1).Select(c => With(CompositeSummary(c), ("attempts_list", LiveAttempts(c["id"])))).ToList();
            var caseIds = All(_lab, "SELECT case_id FROM LAB_CASE_TICKET WHERE ticket1 = ?", ticket1).Select(r => L(r, "case_id")!.Value);
            return new Row
            {
                ["ticket1"] = ticket1,
                ["trip"] = trip,
                ["sidecar"] = SidecarByTickets(new[] { ticket1 }).GetValueOrDefault(ticket1),
                ["bottle"] = bottle,
                ["composites"] = comps,
                ["cases"] = caseIds.Select(i => CaseSummary(GetCaseRow(i))).ToList(),
                ["offsets_applied"] = All(_lab, "SELECT * FROM LAB_OFFSET WHERE ticket1 = ? ORDER BY id", ticket1),
                ["audit"] = All(_lab, "SELECT * FROM LAB_AUDIT WHERE entity = 'bottle' AND entity_id = ? ORDER BY id", ticket1),
            };
        }

        // ── router ──────────────────────────────────────────────────────────
        static long Id(Match m, int g = 1) => long.Parse(m.Groups[g].Value);

        static readonly (string method, Regex re, Func<ChemLabService, Match, Row> fn)[] Routes =
        {
            ("GET",   new Regex(@"^/bottles$"),                     (s, m) => s.GetBottles()),
            ("PUT",   new Regex(@"^/bottles$"),                     (s, m) => s.PutBottles()),
            ("GET",   new Regex(@"^/composites$"),                  (s, m) => s.ListComposites()),
            ("POST",  new Regex(@"^/composites$"),                  (s, m) => s.CreateComposite()),
            ("GET",   new Regex(@"^/composites/(\d+)$"),            (s, m) => s.GetComposite(Id(m))),
            ("PUT",   new Regex(@"^/composites/(\d+)$"),            (s, m) => s.UpdateComposite(Id(m))),
            ("DELETE",new Regex(@"^/composites/(\d+)$"),            (s, m) => s.DeleteComposite(Id(m))),
            ("POST",  new Regex(@"^/composites/(\d+)/attempts$"),   (s, m) => s.AddAttempt(Id(m))),
            ("PUT",   new Regex(@"^/composites/(\d+)/final$"),      (s, m) => s.SetFinal(Id(m))),
            ("DELETE",new Regex(@"^/composites/(\d+)/final$"),      (s, m) => s.UnsetFinal(Id(m))),
            ("PUT",   new Regex(@"^/composites/(\d+)/attempts/(\d+)$"), (s, m) => s.EditAttempt(Id(m), Id(m, 2))),
            ("DELETE",new Regex(@"^/composites/(\d+)/attempts/(\d+)$"), (s, m) => s.DeleteAttempt(Id(m), Id(m, 2))),
            ("POST",  new Regex(@"^/composites/(\d+)/ext-sends$"),  (s, m) => s.CreateExtSend(Id(m))),
            ("GET",   new Regex(@"^/ext-sends$"),                   (s, m) => s.ListExtSends()),
            ("GET",   new Regex(@"^/ext-sends/(\d+)$"),             (s, m) => s.GetExtSend(Id(m))),
            ("POST",  new Regex(@"^/ext-sends/(\d+)/result$"),      (s, m) => s.ExtResult(Id(m))),
            ("POST",  new Regex(@"^/ext-sends/(\d+)/cancel$"),      (s, m) => s.CancelExtSend(Id(m))),
            ("GET",   new Regex(@"^/pipeline$"),                    (s, m) => s.Pipeline()),
            ("POST",  new Regex(@"^/memos/(\d+)/void$"),            (s, m) => s.VoidMemo(Id(m))),
            ("POST",  new Regex(@"^/cases/(\d+)/offsets/(\d+)/void$"), (s, m) => s.VoidOffset(Id(m), Id(m, 2))),
            ("GET",   new Regex(@"^/memos$"),                       (s, m) => s.ListMemos()),
            ("GET",   new Regex(@"^/memos/preview$"),               (s, m) => s.MemoPreview(s._ctx.Query.GetValueOrDefault("chemical"), s._ctx.Query.GetValueOrDefault("from"), s._ctx.Query.GetValueOrDefault("to"))),
            ("POST",  new Regex(@"^/memos$"),                       (s, m) => s.CreateMemo()),
            ("GET",   new Regex(@"^/memos/(\d+)$"),                 (s, m) => s.GetMemo(Id(m))),
            ("GET",   new Regex(@"^/cases$"),                       (s, m) => s.ListCases()),
            ("GET",   new Regex(@"^/cases/(\d+)$"),                 (s, m) => s.GetCase(Id(m))),
            ("PATCH", new Regex(@"^/cases/(\d+)$"),                 (s, m) => s.PatchCase(Id(m))),
            ("POST",  new Regex(@"^/cases/(\d+)/tasks$"),           (s, m) => s.AddTask(Id(m))),
            ("PATCH", new Regex(@"^/cases/(\d+)/tasks/(\d+)$"),     (s, m) => s.DoneTask(Id(m), Id(m, 2))),
            ("GET",   new Regex(@"^/offset-candidates$"),           (s, m) => s.OffsetCandidates()),
            ("POST",  new Regex(@"^/cases/(\d+)/offsets$"),         (s, m) => s.AddOffset(Id(m))),
            ("GET",   new Regex(@"^/trace/([^/]+)$"),               (s, m) => s.Trace(Uri.UnescapeDataString(m.Groups[1].Value))),
        };

        /// <summary>Dispatch one request. Writes run in a single BEGIN IMMEDIATE transaction (incl. audit).</summary>
        public (int status, Row body) Handle(ChemLabRequest ctx)
        {
            _ctx = ctx;
            try
            {
                foreach (var (method, re, fn) in Routes)
                {
                    if (!string.Equals(method, ctx.Method, StringComparison.OrdinalIgnoreCase)) continue;
                    var m = re.Match(ctx.Path);
                    if (!m.Success) continue;

                    var write = method != "GET";
                    if (write && string.IsNullOrWhiteSpace(ctx.Actor)) throw Bad("ไม่มีข้อมูลผู้บันทึก (actor)");
                    Row result;
                    if (write)
                    {
                        Exec(_lab, "BEGIN IMMEDIATE");
                        try
                        {
                            result = fn(this, m);
                            Exec(_lab, "COMMIT");
                        }
                        catch
                        {
                            try { Exec(_lab, "ROLLBACK"); } catch { /* already rolled back */ }
                            throw;
                        }
                    }
                    else result = fn(this, m);

                    var outp = new Row { ["ok"] = true };
                    foreach (var kv in result) outp[kv.Key] = kv.Value;
                    return (200, outp);
                }
                return (404, new Row { ["error"] = $"No chemlab route: {ctx.Method} {ctx.Path}" });
            }
            catch (ChemLabException e)
            {
                return (e.Status, new Row { ["error"] = e.Message });
            }
            catch (SqliteException e) when (e.SqliteErrorCode == 19) // SQLITE_CONSTRAINT
            {
                return (409, new Row { ["error"] = e.Message });
            }
        }
    }

    public static class ChemLabHandlers
    {
        public const string Prefix = "/api/chemlab";

        public static string LabDbPath => Path.Combine(AppContext.BaseDirectory, "chemlab.db");

        /// <summary>
        /// Who/when of a request from the LabVenture proxy (routes/chemLab.js callBackend): body
        /// <c>actor: {name, role, bypass}</c> + <c>ts</c> win; else headers <c>X-LabVenture-Actor</c>
        /// (encodeURIComponent of the Thai name) / <c>X-LabVenture-Ts</c>; else Thai time now (ISO, InvariantCulture).
        /// </summary>
        internal static (string? Actor, string Ts) ResolveActorTs(JsonElement body, string? actorHeader, string? tsHeader, DateTime utcNow)
        {
            string? actor = null, ts = null;
            if (body.ValueKind == JsonValueKind.Object)
            {
                if (body.TryGetProperty("actor", out var a) && a.ValueKind == JsonValueKind.Object &&
                    a.TryGetProperty("name", out var an) && an.ValueKind == JsonValueKind.String)
                    actor = an.GetString();
                if (body.TryGetProperty("ts", out var t) && t.ValueKind == JsonValueKind.String)
                    ts = t.GetString();
            }
            if (string.IsNullOrWhiteSpace(actor) && !string.IsNullOrWhiteSpace(actorHeader))
                actor = Uri.UnescapeDataString(actorHeader);
            if (string.IsNullOrWhiteSpace(ts))
                ts = !string.IsNullOrWhiteSpace(tsHeader)
                    ? tsHeader
                    : utcNow.AddHours(7).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'+07:00'", System.Globalization.CultureInfo.InvariantCulture);
            return (string.IsNullOrWhiteSpace(actor) ? null : actor, ts!);
        }

        public static bool Matches(string path) =>
            path.StartsWith(Prefix + "/", StringComparison.OrdinalIgnoreCase);

        public static async Task HandleAsync(HttpListenerContext hc, string path, CancellationToken ct)
        {
            var req = hc.Request;
            var resp = hc.Response;
            int status;
            Row body;
            try
            {
                string text = "";
                if (req.HasEntityBody)
                {
                    using var sr = new StreamReader(req.InputStream, Encoding.UTF8, detectEncodingFromByteOrderMarks: true, leaveOpen: true);
                    text = await sr.ReadToEndAsync(ct).ConfigureAwait(false);
                }
                JsonElement json = default;
                if (!string.IsNullOrWhiteSpace(text))
                {
                    using var doc = JsonDocument.Parse(text);
                    json = doc.RootElement.Clone();
                }

                var query = new Dictionary<string, string>();
                var qs = HttpUtility.ParseQueryString(req.Url?.Query ?? "");
                foreach (var k in qs.AllKeys)
                    if (k != null && qs[k] is { } v) query[k] = v;

                var (actor, ts) = ResolveActorTs(json, req.Headers["X-LabVenture-Actor"], req.Headers["X-LabVenture-Ts"], DateTime.UtcNow);

                var sub = path.Length > Prefix.Length ? path[Prefix.Length..] : "/";
                var chemDb = MdbReaderSafe.ResolveActiveChemDbPath(AppContext.BaseDirectory);
                using var svc = new ChemLabService(LabDbPath, chemDb);
                (status, body) = svc.Handle(new ChemLabRequest
                {
                    Method = req.HttpMethod.ToUpperInvariant(),
                    Path = sub,
                    Query = query,
                    Body = json,
                    Actor = actor,
                    Ts = ts!,
                });
            }
            catch (JsonException ex)
            {
                status = 400;
                body = new Row { ["error"] = "Invalid JSON: " + ex.Message };
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[CHEMLAB] {req.HttpMethod} {path} failed: {ex}");
                status = 500;
                body = new Row { ["error"] = ex.Message };
            }

            try
            {
                var bytes = JsonSerializer.SerializeToUtf8Bytes(body, ChemLabService.JsonOpt);
                resp.StatusCode = status;
                resp.ContentType = "application/json; charset=utf-8";
                resp.Headers["Cache-Control"] = "no-store";
                resp.ContentLength64 = bytes.Length;
                await resp.OutputStream.WriteAsync(bytes, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException or OperationCanceledException)
            {
                // client went away
            }
            finally
            {
                try { resp.OutputStream.Close(); } catch { }
            }
        }
    }
}
