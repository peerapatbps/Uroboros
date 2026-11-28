#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    // =====================================================================================
    // Connector box — runtime store (design 07 §5, §8 step 4).
    // ev_trigger  : what the detector emitted — append-only (DB triggers refuse UPDATE/DELETE)
    // ev_event    : one row in the log list; status/check/cause/severity stay NULL until the checker fills them
    // ev_case     : one problem; open event + close event → duration_sec (KPI later)
    // ev_audit    : who changed what, when — append-only
    // All times are stored as INTEGER unix ms (UTC): culture-free, sortable. Same DB as the registry,
    // FKs point at cb_* ids, so a registry import cannot delete rows that the log still references.
    // =====================================================================================

    public sealed record EvTrigger(long Id, long ParamId, long SignalId, long? EquipmentId, long DetectorId, char Dir,
                                   DateTimeOffset T, double Before, double At, double Z, double Sigma, DateTimeOffset CreatedAt);

    public sealed record EvEvent(long Id, long ParamId, long? GroupId, char Dir, DateTimeOffset T,
                                 string? Status, string? CheckResult, string? Cause, string? Severity, string? FactsJson,
                                 double? SpBefore, double? SpAfter, double? Pv, double? Tol,
                                 DateTimeOffset? CheckDue, int CheckTries, string? AckBy, DateTimeOffset? AckAt,
                                 long? RuleId, long? RulesetId, int? RulesetVersion, long? CaseId, string? CaseAction,
                                 DateTimeOffset? CaseDoneAt,
                                 DateTimeOffset CreatedAt, DateTimeOffset UpdatedAt);

    public sealed record EvCase(long Id, string Scope, long ParamId, long? GroupId, string State,
                                DateTimeOffset TOpen, DateTimeOffset? TClose, double? DurationSec, string? CloseReason,
                                long OpenEventId, long? CloseEventId);

    public sealed record EvCaseEvent(long CaseId, long EventId, string Role, long? EquipmentId);

    public sealed record EvAudit(long Id, DateTimeOffset Ts, long? EventId, long? CaseId, string Field,
                                 string? Old, string? New, string By);

    /// <summary>New trigger from the detector box (ids filled by the box wiring from the registry).</summary>
    public sealed record NewTrigger(long ParamId, long SignalId, long? EquipmentId, long DetectorId, DetectorTrigger T);

    /// <summary>New event: param + first trigger(s). Ruleset id/version are snapshotted from the param at creation.</summary>
    public sealed record NewEvent(long ParamId, char Dir, DateTimeOffset T, IReadOnlyList<long> TriggerIds,
                                  DateTimeOffset? CheckDue = null, double? SpBefore = null, double? Pv = null);

    /// <summary>What the checker decided. Null fields are left unchanged. CaseAction (none|open|attach|close|switchover)
    /// is the rule's instruction for the case box; RulesetVersion = version of the rules used for this verdict.</summary>
    public sealed record EventVerdict(string? Status, string? CheckResult, string? Cause, string? Severity, long? RuleId,
                                      string? FactsJson = null, double? SpAfter = null, double? Pv = null, double? Tol = null,
                                      string? CaseAction = null, int? RulesetVersion = null);

    public sealed record EventFilter(string? Status = null, bool? Pending = null, long? ParamId = null, long? GroupId = null,
                                     DateTimeOffset? Since = null, bool? Acked = null, int Limit = 200, string? Severity = null);

    public static class EvVocab
    {
        public static readonly string[] CaseRoles = { "open", "attach", "close", "swap_out", "swap_in" };
        public static readonly string[] CloseReasons = { "paired", "switchover", "operator_closed", "timeout" };
        public static readonly string[] CaseActions = { "none", "open", "attach", "close", "switchover" };
    }

    public sealed class CbRuntimeStore
    {
        private readonly string _dbPath;
        private readonly Func<DateTimeOffset> _now;

        public CbRuntimeStore(string dbPath, Func<DateTimeOffset>? now = null)
        {
            _dbPath = dbPath;
            _now = now ?? (() => DateTimeOffset.UtcNow);
        }

        internal const string Ddl = @"
CREATE TABLE IF NOT EXISTS ev_trigger (
  id           INTEGER PRIMARY KEY,
  param_id     INTEGER NOT NULL REFERENCES cb_param(id),
  signal_id    INTEGER NOT NULL REFERENCES cb_signal(id),
  equipment_id INTEGER REFERENCES cb_equipment(id),
  detector_id  INTEGER NOT NULL REFERENCES cb_detector(id),
  dir          TEXT NOT NULL CHECK (dir IN ('+','-')),
  t            INTEGER NOT NULL,
  before       REAL NOT NULL,
  at           REAL NOT NULL,
  z            REAL NOT NULL,
  sigma        REAL NOT NULL,
  created_at   INTEGER NOT NULL
);
CREATE TRIGGER IF NOT EXISTS ev_trigger_no_update BEFORE UPDATE ON ev_trigger
BEGIN SELECT RAISE(ABORT, 'ev_trigger is append-only'); END;
CREATE TRIGGER IF NOT EXISTS ev_trigger_no_delete BEFORE DELETE ON ev_trigger
BEGIN SELECT RAISE(ABORT, 'ev_trigger is append-only'); END;

CREATE TABLE IF NOT EXISTS ev_case (
  id             INTEGER PRIMARY KEY,
  scope          TEXT NOT NULL CHECK (scope IN ('param','group')),
  param_id       INTEGER NOT NULL REFERENCES cb_param(id),
  group_id       INTEGER REFERENCES cb_group(id),
  state          TEXT NOT NULL CHECK (state IN ('open','closed')),
  t_open         INTEGER NOT NULL,
  t_close        INTEGER,
  duration_sec   REAL,
  close_reason   TEXT CHECK (close_reason IS NULL OR close_reason IN ('paired','switchover','operator_closed','timeout')),
  open_event_id  INTEGER NOT NULL REFERENCES ev_event(id),
  close_event_id INTEGER REFERENCES ev_event(id),
  CHECK ((scope = 'group') = (group_id IS NOT NULL)),
  CHECK ((state = 'open' AND t_close IS NULL AND close_reason IS NULL)
      OR (state = 'closed' AND t_close IS NOT NULL AND close_reason IS NOT NULL AND duration_sec IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_ev_case_open_param ON ev_case(param_id) WHERE state = 'open';

CREATE TABLE IF NOT EXISTS ev_event (
  id              INTEGER PRIMARY KEY,
  param_id        INTEGER NOT NULL REFERENCES cb_param(id),
  group_id        INTEGER REFERENCES cb_group(id),
  dir             TEXT NOT NULL CHECK (dir IN ('+','-')),
  t               INTEGER NOT NULL,
  status          TEXT,
  check_result    TEXT,
  cause           TEXT,
  severity        TEXT,
  facts_json      TEXT,
  sp_before       REAL,
  sp_after        REAL,
  pv              REAL,
  tol             REAL,
  check_due       INTEGER,
  check_tries     INTEGER NOT NULL DEFAULT 0,
  ack_by          TEXT,
  ack_at          INTEGER,
  rule_id         INTEGER REFERENCES cb_rule(id),
  ruleset_id      INTEGER REFERENCES cb_ruleset(id),
  ruleset_version INTEGER,
  case_id         INTEGER REFERENCES ev_case(id),
  case_action     TEXT CHECK (case_action IS NULL OR case_action IN ('none','open','attach','close','switchover')),
  case_done_at    INTEGER,
  created_at      INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL,
  CHECK ((ack_by IS NULL) = (ack_at IS NULL))
);
CREATE INDEX IF NOT EXISTS ix_ev_event_param_t ON ev_event(param_id, t);
CREATE INDEX IF NOT EXISTS ix_ev_event_t       ON ev_event(t);
CREATE INDEX IF NOT EXISTS ix_ev_event_due     ON ev_event(check_due) WHERE status IS NULL;
CREATE INDEX IF NOT EXISTS ix_ev_event_case_todo ON ev_event(t) WHERE case_action IS NOT NULL AND case_done_at IS NULL;

CREATE TABLE IF NOT EXISTS ev_event_trigger (
  event_id   INTEGER NOT NULL REFERENCES ev_event(id),
  trigger_id INTEGER NOT NULL UNIQUE REFERENCES ev_trigger(id),
  PRIMARY KEY (event_id, trigger_id)
);

CREATE TABLE IF NOT EXISTS ev_case_event (
  id           INTEGER PRIMARY KEY,
  case_id      INTEGER NOT NULL REFERENCES ev_case(id),
  event_id     INTEGER NOT NULL REFERENCES ev_event(id),
  role         TEXT NOT NULL CHECK (role IN ('open','attach','close','swap_out','swap_in')),
  equipment_id INTEGER REFERENCES cb_equipment(id),
  UNIQUE (case_id, event_id, role, equipment_id)
);
CREATE INDEX IF NOT EXISTS ix_ev_case_event_event ON ev_case_event(event_id);

CREATE TABLE IF NOT EXISTS ev_audit (
  id       INTEGER PRIMARY KEY,
  ts       INTEGER NOT NULL,
  event_id INTEGER REFERENCES ev_event(id),
  case_id  INTEGER REFERENCES ev_case(id),
  field    TEXT NOT NULL,
  old      TEXT,
  new      TEXT,
  by       TEXT NOT NULL,
  CHECK ((event_id IS NULL) <> (case_id IS NULL))
);
CREATE INDEX IF NOT EXISTS ix_ev_audit_event ON ev_audit(event_id);
CREATE INDEX IF NOT EXISTS ix_ev_audit_case  ON ev_audit(case_id);
CREATE TRIGGER IF NOT EXISTS ev_audit_no_update BEFORE UPDATE ON ev_audit
BEGIN SELECT RAISE(ABORT, 'ev_audit is append-only'); END;
CREATE TRIGGER IF NOT EXISTS ev_audit_no_delete BEFORE DELETE ON ev_audit
BEGIN SELECT RAISE(ABORT, 'ev_audit is append-only'); END;
";

        internal SqliteConnection Open()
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
            using var cmd = c.CreateCommand();
            cmd.CommandText = "PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 3000;";
            cmd.ExecuteNonQuery();
            return c;
        }

        /// <summary>Creates cb_* (registry) and ev_* tables. Safe to call repeatedly.</summary>
        public void EnsureSchema()
        {
            using var c = Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = CbRegistryStore.Ddl + Ddl;
            cmd.ExecuteNonQuery();
            // ruleset is optional (param without rules): older files have NOT NULL ruleset columns
            var rebuilt = CbRegistryStore.Migrate(c);
            rebuilt |= CbSchemaMigration.RebuildIfNeeded(c, Ddl, "ev_event",
                cols => cols.TryGetValue("ruleset_id", out var a) && a || cols.TryGetValue("ruleset_version", out var b) && b);
            if (rebuilt) cmd.ExecuteNonQuery(); // indexes go with a rebuilt table
        }

        /// <summary>Unit of work: everything inside commits together or not at all.</summary>
        public T Run<T>(Func<CbRuntimeTx, T> work)
        {
            using var c = Open();
            using var tx = c.BeginTransaction();
            var u = new CbRuntimeTx(c, tx, _now);
            var r = work(u);
            tx.Commit();
            return r;
        }

        public void Run(Action<CbRuntimeTx> work) => Run(u => { work(u); return 0; });

        // convenience single-operation wrappers
        public long AddTrigger(NewTrigger t) => Run(u => u.AddTrigger(t));
        public long CreateEvent(NewEvent e) => Run(u => u.CreateEvent(e));
        public bool Ack(long eventId, string by) => Run(u => u.Ack(eventId, by));
        public EvEvent? GetEvent(long id) => Run(u => u.GetEvent(id));
        public EvCase? GetCase(long id) => Run(u => u.GetCase(id));
        public EvCase? GetOpenCase(long paramId) => Run(u => u.GetOpenCase(paramId));
        public List<EvEvent> ListEvents(EventFilter f) => Run(u => u.ListEvents(f));
        public List<EvCase> ListCases(string? state = null, long? paramId = null, int limit = 200, DateTimeOffset? since = null)
            => Run(u => u.ListCases(state, paramId, limit, since));
        public List<EvEvent> DueEvents(DateTimeOffset now, int limit = 100) => Run(u => u.DueEvents(now, limit));
        public List<EvEvent> PendingCaseActions(int limit = 100) => Run(u => u.PendingCaseActions(limit));
        public List<EvTrigger> TriggersOf(long eventId) => Run(u => u.TriggersOf(eventId));
        public List<EvCaseEvent> CaseEvents(long caseId) => Run(u => u.CaseEvents(caseId));
        public List<EvAudit> AuditOf(long? eventId = null, long? caseId = null) => Run(u => u.AuditOf(eventId, caseId));
    }

    /// <summary>Operations on the runtime store inside one transaction.</summary>
    public sealed class CbRuntimeTx
    {
        private readonly SqliteConnection _c;
        private readonly SqliteTransaction _tx;
        private readonly Func<DateTimeOffset> _now;

        internal CbRuntimeTx(SqliteConnection c, SqliteTransaction tx, Func<DateTimeOffset> now)
        {
            _c = c; _tx = tx; _now = now;
        }

        private long NowMs => _now().ToUnixTimeMilliseconds();

        // -------------------------------------------------------------- trigger

        public long AddTrigger(NewTrigger n)
        {
            var t = n.T;
            if (t.Dir is not ('+' or '-')) throw new ArgumentException($"trigger dir must be + or -, got '{t.Dir}'");
            return Scalar(@"INSERT INTO ev_trigger(param_id, signal_id, equipment_id, detector_id, dir, t, before, at, z, sigma, created_at)
                            VALUES ($p, $s, $e, $d, $dir, $t, $b, $a, $z, $sg, $now) RETURNING id",
                ("$p", n.ParamId), ("$s", n.SignalId), ("$e", n.EquipmentId), ("$d", n.DetectorId), ("$dir", t.Dir.ToString()),
                ("$t", t.T.ToUnixTimeMilliseconds()), ("$b", t.Before), ("$a", t.At), ("$z", t.Z), ("$sg", t.Sigma), ("$now", NowMs));
        }

        // -------------------------------------------------------------- event

        public long CreateEvent(NewEvent e)
        {
            if (e.Dir is not ('+' or '-')) throw new ArgumentException($"event dir must be + or -, got '{e.Dir}'");
            if (e.TriggerIds.Count == 0) throw new ArgumentException("event needs at least one trigger");

            // group + ruleset + version snapshot from the registry row of the param (no ruleset = null, null)
            long? groupId = null; long? rulesetId = null; int? version = null; var found = false;
            Read("SELECT p.group_id, p.ruleset_id, r.version FROM cb_param p LEFT JOIN cb_ruleset r ON r.id = p.ruleset_id WHERE p.id = $p",
                r =>
                {
                    groupId = r.IsDBNull(0) ? null : r.GetInt64(0);
                    rulesetId = r.IsDBNull(1) ? null : r.GetInt64(1);
                    version = r.IsDBNull(2) ? null : r.GetInt32(2);
                    found = true;
                },
                ("$p", e.ParamId));
            if (!found) throw new InvalidOperationException($"cb_param {e.ParamId} not found");

            var now = NowMs;
            var id = Scalar(@"INSERT INTO ev_event(param_id, group_id, dir, t, sp_before, pv, check_due, ruleset_id, ruleset_version,
                                                   created_at, updated_at)
                              VALUES ($p, $g, $dir, $t, $sp, $pv, $due, $rs, $rv, $now, $now) RETURNING id",
                ("$p", e.ParamId), ("$g", groupId), ("$dir", e.Dir.ToString()), ("$t", e.T.ToUnixTimeMilliseconds()),
                ("$sp", e.SpBefore), ("$pv", e.Pv), ("$due", e.CheckDue?.ToUnixTimeMilliseconds()),
                ("$rs", rulesetId), ("$rv", version), ("$now", now));
            foreach (var tid in e.TriggerIds) AttachTrigger(id, tid);
            return id;
        }

        /// <summary>Merge a later trigger (other line / peer pump) into an existing event.</summary>
        public void AttachTrigger(long eventId, long triggerId)
            => Exec("INSERT INTO ev_event_trigger(event_id, trigger_id) VALUES ($e, $t)", ("$e", eventId), ("$t", triggerId));

        /// <summary>Checker filled the verdict. Every changed field gets an audit row.</summary>
        public void ApplyVerdict(long eventId, EventVerdict v, string by)
        {
            var cur = GetEvent(eventId) ?? throw new InvalidOperationException($"ev_event {eventId} not found");
            var sets = new List<string>();
            var ps = new List<(string, object?)> { ("$id", eventId) };
            void Set(string col, object? oldV, object? newV)
            {
                if (newV is null || Equals(oldV, newV)) return;
                sets.Add($"{col} = ${col}");
                ps.Add(("$" + col, newV));
                Audit(eventId, null, col, Text(oldV), Text(newV), by);
            }
            Set("status", cur.Status, v.Status);
            Set("check_result", cur.CheckResult, v.CheckResult);
            Set("cause", cur.Cause, v.Cause);
            Set("severity", cur.Severity, v.Severity);
            Set("rule_id", cur.RuleId, v.RuleId);
            Set("facts_json", cur.FactsJson, v.FactsJson);
            Set("sp_after", cur.SpAfter, v.SpAfter);
            Set("pv", cur.Pv, v.Pv);
            Set("tol", cur.Tol, v.Tol);
            Set("case_action", cur.CaseAction, v.CaseAction);
            Set("ruleset_version", cur.RulesetVersion, v.RulesetVersion);
            if (v.Status != null && cur.CheckDue != null)
            {
                sets.Add("check_due = NULL"); // decided → no longer due
            }
            if (sets.Count == 0) return;
            sets.Add("updated_at = $now");
            ps.Add(("$now", NowMs));
            Exec($"UPDATE ev_event SET {string.Join(", ", sets)} WHERE id = $id", ps.ToArray());
        }

        /// <summary>Case box applied this event's case_action (exactly once).</summary>
        public void MarkCaseDone(long eventId)
            => Exec("UPDATE ev_event SET case_done_at = $now, updated_at = $now WHERE id = $id AND case_done_at IS NULL",
                ("$now", NowMs), ("$id", eventId));

        /// <summary>Decided events whose case_action the case box has not applied yet, oldest first.</summary>
        public List<EvEvent> PendingCaseActions(int limit = 100)
        {
            var list = new List<EvEvent>();
            Read($@"SELECT {EventCols} FROM ev_event WHERE status IS NOT NULL AND case_action IS NOT NULL AND case_done_at IS NULL
                    ORDER BY t, id LIMIT $lim", r => list.Add(ReadEvent(r)), ("$lim", limit));
            return list;
        }

        /// <summary>Diagnostic facts of a check that did not decide (retry). Not audited: no decision changed.</summary>
        public void SetFacts(long eventId, string factsJson)
            => Exec("UPDATE ev_event SET facts_json = $f, updated_at = $now WHERE id = $id",
                ("$f", factsJson), ("$now", NowMs), ("$id", eventId));

        /// <summary>C0 retry: try again at <paramref name="due"/>; increments check_tries.</summary>
        public int Reschedule(long eventId, DateTimeOffset due)
        {
            Exec("UPDATE ev_event SET check_due = $d, check_tries = check_tries + 1, updated_at = $now WHERE id = $id",
                ("$d", due.ToUnixTimeMilliseconds()), ("$now", NowMs), ("$id", eventId));
            return (int)Scalar("SELECT check_tries FROM ev_event WHERE id = $id", ("$id", eventId));
        }

        /// <summary>Operator ack at the log (design §0). Returns false if already acked.</summary>
        public bool Ack(long eventId, string by)
        {
            if (string.IsNullOrWhiteSpace(by)) throw new ArgumentException("ack needs who");
            var now = NowMs;
            var n = Exec("UPDATE ev_event SET ack_by = $by, ack_at = $now, updated_at = $now WHERE id = $id AND ack_by IS NULL",
                ("$by", by), ("$now", now), ("$id", eventId));
            if (n == 0)
            {
                if (GetEvent(eventId) is null) throw new InvalidOperationException($"ev_event {eventId} not found");
                return false;
            }
            Audit(eventId, null, "ack_by", null, by, by);
            return true;
        }

        // -------------------------------------------------------------- case

        /// <summary>Open a case for the event's param (one open case per param). Returns the case id.</summary>
        public long OpenCase(long eventId, string by)
        {
            var e = GetEvent(eventId) ?? throw new InvalidOperationException($"ev_event {eventId} not found");
            if (e.CaseId != null) throw new InvalidOperationException($"ev_event {eventId} already belongs to case {e.CaseId}");
            if (GetOpenCase(e.ParamId) is { } open)
                throw new InvalidOperationException($"param {e.ParamId} already has open case {open.Id}");

            var id = Scalar(@"INSERT INTO ev_case(scope, param_id, group_id, state, t_open, open_event_id)
                              VALUES ($s, $p, $g, 'open', $t, $e) RETURNING id",
                ("$s", e.GroupId is null ? "param" : "group"), ("$p", e.ParamId), ("$g", e.GroupId),
                ("$t", e.T.ToUnixTimeMilliseconds()), ("$e", eventId));
            LinkCase(id, eventId, "open", null);
            Audit(null, id, "state", null, "open", by);
            return id;
        }

        /// <summary>Attach an event to an open case (escalate, swap_out/swap_in member markers).</summary>
        public void AttachToCase(long caseId, long eventId, string role, long? equipmentId = null)
        {
            if (role is "open" or "close") throw new ArgumentException("use OpenCase / CloseCase for open and close");
            var c = GetCase(caseId) ?? throw new InvalidOperationException($"ev_case {caseId} not found");
            if (c.State != "open") throw new InvalidOperationException($"ev_case {caseId} is closed");
            LinkCase(caseId, eventId, role, equipmentId);
        }

        /// <summary>
        /// Close an open case. closeEventId = the event that resolved it (paired / switchover); null for
        /// operator_closed / timeout. t_close = that event's t, else now. duration_sec = t_close − t_open.
        /// </summary>
        public EvCase CloseCase(long caseId, long? closeEventId, string reason, string by)
        {
            if (!EvVocab.CloseReasons.Contains(reason)) throw new ArgumentException($"unknown close_reason '{reason}'");
            var c = GetCase(caseId) ?? throw new InvalidOperationException($"ev_case {caseId} not found");
            if (c.State != "open") throw new InvalidOperationException($"ev_case {caseId} is already closed");

            var tClose = _now();
            if (closeEventId is { } ce)
            {
                var e = GetEvent(ce) ?? throw new InvalidOperationException($"ev_event {ce} not found");
                if (e.ParamId != c.ParamId) throw new InvalidOperationException($"ev_event {ce} belongs to another param");
                tClose = e.T;
                LinkCase(caseId, ce, "close", null);
            }
            if (tClose < c.TOpen) tClose = c.TOpen;
            var dur = (tClose - c.TOpen).TotalSeconds;

            Exec(@"UPDATE ev_case SET state = 'closed', t_close = $t, duration_sec = $d, close_reason = $r, close_event_id = $ce
                   WHERE id = $id",
                ("$t", tClose.ToUnixTimeMilliseconds()), ("$d", dur), ("$r", reason), ("$ce", closeEventId), ("$id", caseId));
            Audit(null, caseId, "state", "open", "closed", by);
            Audit(null, caseId, "close_reason", null, reason, by);
            return GetCase(caseId)!;
        }

        private void LinkCase(long caseId, long eventId, string role, long? equipmentId)
        {
            Exec("INSERT INTO ev_case_event(case_id, event_id, role, equipment_id) VALUES ($c, $e, $r, $q)",
                ("$c", caseId), ("$e", eventId), ("$r", role), ("$q", equipmentId));
            // the event points at its case (first case wins; an event closing a case also belongs to it)
            Exec("UPDATE ev_event SET case_id = $c, updated_at = $now WHERE id = $e AND case_id IS NULL",
                ("$c", caseId), ("$e", eventId), ("$now", NowMs));
        }

        // -------------------------------------------------------------- audit

        /// <summary>Free-text note from an operator on an event or a case (kept in ev_audit, field "note").</summary>
        public void Note(long? eventId, long? caseId, string text, string by)
        {
            if (string.IsNullOrWhiteSpace(text)) return;
            Audit(eventId, caseId, "note", null, text.Trim(), by);
        }

        private void Audit(long? eventId, long? caseId, string field, string? oldV, string? newV, string by)
            => Exec("INSERT INTO ev_audit(ts, event_id, case_id, field, old, new, by) VALUES ($ts, $e, $c, $f, $o, $n, $b)",
                ("$ts", NowMs), ("$e", eventId), ("$c", caseId), ("$f", field), ("$o", oldV), ("$n", newV), ("$b", by));

        private static string? Text(object? v) => v switch
        {
            null => null,
            double d => d.ToString("R", CultureInfo.InvariantCulture),
            long l => l.ToString(CultureInfo.InvariantCulture),
            IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
            _ => v.ToString(),
        };

        // -------------------------------------------------------------- queries

        private const string EventCols = @"id, param_id, group_id, dir, t, status, check_result, cause, severity, facts_json,
            sp_before, sp_after, pv, tol, check_due, check_tries, ack_by, ack_at, rule_id, ruleset_id, ruleset_version,
            case_id, case_action, case_done_at, created_at, updated_at";

        private static EvEvent ReadEvent(SqliteDataReader r) => new(
            r.GetInt64(0), r.GetInt64(1), L(r, 2), r.GetString(3)[0], Ms(r.GetInt64(4)),
            S(r, 5), S(r, 6), S(r, 7), S(r, 8), S(r, 9),
            D(r, 10), D(r, 11), D(r, 12), D(r, 13),
            L(r, 14) is { } due ? Ms(due) : null, r.GetInt32(15), S(r, 16), L(r, 17) is { } ack ? Ms(ack) : null,
            L(r, 18), L(r, 19), L(r, 20) is { } rv ? (int)rv : null, L(r, 21), S(r, 22), L(r, 23) is { } cd ? Ms(cd) : null,
            Ms(r.GetInt64(24)), Ms(r.GetInt64(25)));

        private const string CaseCols = @"id, scope, param_id, group_id, state, t_open, t_close, duration_sec, close_reason,
            open_event_id, close_event_id";

        private static EvCase ReadCase(SqliteDataReader r) => new(
            r.GetInt64(0), r.GetString(1), r.GetInt64(2), L(r, 3), r.GetString(4), Ms(r.GetInt64(5)),
            L(r, 6) is { } tc ? Ms(tc) : null, D(r, 7), S(r, 8), r.GetInt64(9), L(r, 10));

        public EvEvent? GetEvent(long id)
        {
            EvEvent? e = null;
            Read($"SELECT {EventCols} FROM ev_event WHERE id = $id", r => e = ReadEvent(r), ("$id", id));
            return e;
        }

        public List<EvEvent> ListEvents(EventFilter f)
        {
            var where = new List<string>();
            var ps = new List<(string, object?)> { ("$lim", Math.Clamp(f.Limit, 1, 5000)) };
            if (f.Status != null) { where.Add("status = $st"); ps.Add(("$st", f.Status)); }
            if (f.Pending == true) where.Add("status IS NULL");
            if (f.Pending == false) where.Add("status IS NOT NULL");
            if (f.ParamId != null) { where.Add("param_id = $p"); ps.Add(("$p", f.ParamId)); }
            if (f.GroupId != null) { where.Add("group_id = $g"); ps.Add(("$g", f.GroupId)); }
            if (f.Since != null) { where.Add("t >= $since"); ps.Add(("$since", f.Since.Value.ToUnixTimeMilliseconds())); }
            if (f.Acked == true) where.Add("ack_by IS NOT NULL");
            if (f.Acked == false) where.Add("ack_by IS NULL");
            if (f.Severity != null) { where.Add("severity = $sev"); ps.Add(("$sev", f.Severity)); }
            var sql = $"SELECT {EventCols} FROM ev_event" + (where.Count > 0 ? " WHERE " + string.Join(" AND ", where) : "")
                    + " ORDER BY t DESC, id DESC LIMIT $lim";
            var list = new List<EvEvent>();
            Read(sql, r => list.Add(ReadEvent(r)), ps.ToArray());
            return list;
        }

        /// <summary>Events the checker still has to decide and whose check_due has passed (oldest first).</summary>
        public List<EvEvent> DueEvents(DateTimeOffset now, int limit = 100)
        {
            var list = new List<EvEvent>();
            Read($@"SELECT {EventCols} FROM ev_event WHERE status IS NULL AND (check_due IS NULL OR check_due <= $now)
                    ORDER BY COALESCE(check_due, t), id LIMIT $lim",
                r => list.Add(ReadEvent(r)), ("$now", now.ToUnixTimeMilliseconds()), ("$lim", limit));
            return list;
        }

        public EvCase? GetCase(long id)
        {
            EvCase? c = null;
            Read($"SELECT {CaseCols} FROM ev_case WHERE id = $id", r => c = ReadCase(r), ("$id", id));
            return c;
        }

        public EvCase? GetOpenCase(long paramId)
        {
            EvCase? c = null;
            Read($"SELECT {CaseCols} FROM ev_case WHERE param_id = $p AND state = 'open'", r => c = ReadCase(r), ("$p", paramId));
            return c;
        }

        public List<EvCase> ListCases(string? state = null, long? paramId = null, int limit = 200, DateTimeOffset? since = null)
        {
            var where = new List<string>();
            var ps = new List<(string, object?)> { ("$lim", Math.Clamp(limit, 1, 5000)) };
            if (since != null) { where.Add("t_open >= $since"); ps.Add(("$since", since.Value.ToUnixTimeMilliseconds())); }
            if (state != null) { where.Add("state = $s"); ps.Add(("$s", state)); }
            if (paramId != null) { where.Add("param_id = $p"); ps.Add(("$p", paramId)); }
            var list = new List<EvCase>();
            Read($"SELECT {CaseCols} FROM ev_case" + (where.Count > 0 ? " WHERE " + string.Join(" AND ", where) : "")
                 + " ORDER BY t_open DESC, id DESC LIMIT $lim", r => list.Add(ReadCase(r)), ps.ToArray());
            return list;
        }

        public List<EvTrigger> TriggersOf(long eventId)
        {
            var list = new List<EvTrigger>();
            Read(@"SELECT t.id, t.param_id, t.signal_id, t.equipment_id, t.detector_id, t.dir, t.t, t.before, t.at, t.z, t.sigma, t.created_at
                   FROM ev_event_trigger et JOIN ev_trigger t ON t.id = et.trigger_id WHERE et.event_id = $e ORDER BY t.t, t.id",
                r => list.Add(new EvTrigger(r.GetInt64(0), r.GetInt64(1), r.GetInt64(2), L(r, 3), r.GetInt64(4), r.GetString(5)[0],
                    Ms(r.GetInt64(6)), r.GetDouble(7), r.GetDouble(8), r.GetDouble(9), r.GetDouble(10), Ms(r.GetInt64(11)))),
                ("$e", eventId));
            return list;
        }

        public List<EvCaseEvent> CaseEvents(long caseId)
        {
            var list = new List<EvCaseEvent>();
            Read("SELECT case_id, event_id, role, equipment_id FROM ev_case_event WHERE case_id = $c ORDER BY id",
                r => list.Add(new EvCaseEvent(r.GetInt64(0), r.GetInt64(1), r.GetString(2), L(r, 3))), ("$c", caseId));
            return list;
        }

        public List<EvAudit> AuditOf(long? eventId = null, long? caseId = null)
        {
            var list = new List<EvAudit>();
            Read(@"SELECT id, ts, event_id, case_id, field, old, new, by FROM ev_audit
                   WHERE ($e IS NULL OR event_id = $e) AND ($c IS NULL OR case_id = $c) ORDER BY id",
                r => list.Add(new EvAudit(r.GetInt64(0), Ms(r.GetInt64(1)), L(r, 2), L(r, 3), r.GetString(4), S(r, 5), S(r, 6), r.GetString(7))),
                ("$e", eventId), ("$c", caseId));
            return list;
        }

        // -------------------------------------------------------------- sql helpers

        private static DateTimeOffset Ms(long ms) => DateTimeOffset.FromUnixTimeMilliseconds(ms);
        private static string? S(SqliteDataReader r, int i) => r.IsDBNull(i) ? null : r.GetString(i);
        private static long? L(SqliteDataReader r, int i) => r.IsDBNull(i) ? null : r.GetInt64(i);
        private static double? D(SqliteDataReader r, int i) => r.IsDBNull(i) ? null : r.GetDouble(i);

        private SqliteCommand Cmd(string sql, (string, object?)[] ps)
        {
            var cmd = _c.CreateCommand();
            cmd.Transaction = _tx;
            cmd.CommandText = sql;
            foreach (var (k, v) in ps) cmd.Parameters.AddWithValue(k, v ?? DBNull.Value);
            return cmd;
        }

        private int Exec(string sql, params (string, object?)[] ps)
        {
            using var cmd = Cmd(sql, ps);
            return cmd.ExecuteNonQuery();
        }

        private long Scalar(string sql, params (string, object?)[] ps)
        {
            using var cmd = Cmd(sql, ps);
            return Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        private void Read(string sql, Action<SqliteDataReader> row, params (string, object?)[] ps)
        {
            using var cmd = Cmd(sql, ps);
            using var r = cmd.ExecuteReader();
            while (r.Read()) row(r);
        }
    }
}
