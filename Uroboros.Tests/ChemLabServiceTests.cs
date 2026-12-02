using System.IO;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;
using Row = System.Collections.Generic.Dictionary<string, object?>;

// End-to-end tests of the /api/chemlab contract against temp chem.db + chemlab.db
// (mirrors LabVenture handoff2609 sequence SQ2 and the D15 lock rules).
public class ChemLabServiceTests : IDisposable
{
    private readonly string _chem = Path.Combine(Path.GetTempPath(), "chem_test_" + Guid.NewGuid().ToString("N") + ".db");
    private readonly string _lab = Path.Combine(Path.GetTempPath(), "chemlab_test_" + Guid.NewGuid().ToString("N") + ".db");
    private const string Ts = "2026-09-27T10:00:00.000+07:00";

    public ChemLabServiceTests()
    {
        using var conn = new SqliteConnection($"Data Source={_chem}");
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE WDATA (STAT TEXT, TRUCK TEXT, CARTYPE TEXT, COMPANY TEXT, PRODUCT TEXT, DAYIN TEXT, TMIN TEXT,
                                W1 REAL, DAYOUT TEXT, TMOUT TEXT, W2 REAL, TICKET1 TEXT, TICKET2 TEXT);
            CREATE TABLE COMPANY (CODE TEXT, NAME TEXT);
            CREATE TABLE SIDECAR_UNLOAD (ID TEXT PRIMARY KEY, TICKET1 TEXT, SG REAL, TEMP_C REAL, BILL_BOOK TEXT, BILL_NO TEXT,
                                         IS_COMPLETE INTEGER, CREATED_BY TEXT, UPDATED_AT TEXT);
            CREATE TABLE SIDECAR_FILL (UNLOAD_ID TEXT, SEQ INTEGER, TANK TEXT, LEVEL_BEFORE REAL, LEVEL_AFTER REAL, AFTER_AT TEXT);
            INSERT INTO COMPANY VALUES ('05','บริษัท ทดสอบ');
            INSERT INTO WDATA VALUES ('2','70-1111','1','05','03','2026-09-26','08:00',24880,'2026-09-26','09:00',10765,'T1','X1');
            INSERT INTO WDATA VALUES ('2','70-2222','1','05','03','2026-09-26','10:00',24575,'2026-09-26','11:00',9970,'T2','X2');
            INSERT INTO WDATA VALUES ('2','70-3333','1','05','03','2026-09-27','08:00',26000,'2026-09-27','09:00',10000,'T3','X3');
            INSERT INTO WDATA VALUES ('1','70-4444','1','05','03','2026-09-27','12:00',26000,'','',0,'T4','X4');
            INSERT INTO SIDECAR_UNLOAD VALUES ('U1','T1',1.23,30,'B1','001',1,'op','2026-09-26');
            INSERT INTO SIDECAR_FILL VALUES ('U1',1,'TK1',4,15,'2026-09-26 09:30');
            """;
        cmd.ExecuteNonQuery();
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        foreach (var f in new[] { _chem, _lab })
            foreach (var suffix in new[] { "", "-wal", "-shm" })
                try { File.Delete(f + suffix); } catch { }
    }

    private (int status, Row body) Call(string method, string path, object? body = null, Dictionary<string, string>? query = null, string? actor = "นักวิทย์ ทดสอบ")
    {
        using var svc = new ChemLabService(_lab, _chem);
        var json = body == null ? default : JsonSerializer.SerializeToElement(body);
        return svc.Handle(new ChemLabRequest { Method = method, Path = path, Body = json, Query = query ?? new(), Actor = actor, Ts = Ts });
    }

    private Row Ok(string method, string path, object? body = null, Dictionary<string, string>? query = null)
    {
        var (status, r) = Call(method, path, body, query);
        Assert.True(status == 200, $"{method} {path} → {status}: {(r.TryGetValue("error", out var e) ? e : "")}");
        return r;
    }

    private static JsonElement J(object o) => JsonSerializer.SerializeToElement(o, ChemLabService.JsonOpt);

    private static readonly object[] Tasks =
    {
        new { title = "แจ้งผู้ขาย" },
        new { title = "ตัดยอดชดเชยครบ", auto_key = "offset_complete" },
    };

    private long ReceiveAndComposite()
    {
        Ok("PUT", "/bottles", new { items = new[] { new { ticket1 = "T1", status = "received" }, new { ticket1 = "T2", status = "received" } } });
        return Mix("T1", "T2");
    }

    private long Mix(params string[] tickets)
    {
        var comp = Ok("POST", "/composites", new { date = "2026-09-26", chemical = "PACL", company = "05", tickets });
        return J(comp["composite"]!).GetProperty("id").GetInt64();
    }

    private static object FailAttempt(double al) => new
    {
        test_source = "inhouse",
        values = new { al2o3 = al },
        param_verdicts = new { al2o3 = "fail" },
        verdict = "fail",
        key_param = "al2o3",
        key_value = al,
        key_min = 10.0,
    };

    [Fact]
    public void Bottles_GroupsTripsWithSidecar()
    {
        var r = Ok("GET", "/bottles", query: new() { ["date"] = "2026-09-26" });
        var g = J(r["groups"]!)[0];
        Assert.Equal(2, g.GetProperty("expected").GetInt32());
        Assert.Equal(2, g.GetProperty("pending").GetInt32());
        Assert.Equal("บริษัท ทดสอบ", g.GetProperty("company_name").GetString());
        var row = g.GetProperty("rows")[0];
        Assert.Equal(14115, row.GetProperty("net_kg").GetDouble());
        Assert.Equal(1.23, row.GetProperty("sidecar").GetProperty("sg").GetDouble());
        Assert.True(row.GetProperty("sidecar").GetProperty("is_complete").GetBoolean());
        Assert.Equal(JsonValueKind.Null, g.GetProperty("rows")[1].GetProperty("sidecar").ValueKind);
    }

    [Fact]
    public void Sq2_FailCaseOffsetClose()
    {
        var cid = ReceiveAndComposite();
        Ok("POST", $"/composites/{cid}/attempts", FailAttempt(8));
        var c2 = Ok("POST", $"/composites/{cid}/attempts", FailAttempt(8.5));
        var attempts = J(c2["attempts"]!);
        Assert.Equal(2, attempts.GetArrayLength());
        Assert.Equal(8.5, attempts[1].GetProperty("values").GetProperty("al2o3").GetDouble());
        var a2 = attempts[1].GetProperty("id").GetInt64();

        var fin = Ok("PUT", $"/composites/{cid}/final", new { attempt_id = a2, task_template = Tasks });
        var oc = J(fin["opened_case"]!);
        // (14115 + 14605) × (1 − 8.5/10) = 4308
        Assert.Equal(4308, oc.GetProperty("suggested_kg").GetDouble());
        var caseId = oc.GetProperty("id").GetInt64();

        // locks
        Assert.Equal(409, Call("PUT", $"/composites/{cid}/final", new { attempt_id = a2, reason = "x" }).status);       // already final
        Assert.Equal(409, Call("PUT", $"/composites/{cid}/attempts/{a2}", new { test_source = "inhouse", verdict = "fail", reason = "x" }).status); // final attempt locked
        Assert.Equal(409, Call("PUT", "/bottles", new { items = new[] { new { ticket1 = "T1", status = "not_received" } }, reason = "x" }).status);

        // offset candidates: only T3 (after sample date, STAT 2, not own tickets)
        var cand = J(Ok("GET", "/offset-candidates", query: new() { ["case_id"] = caseId.ToString() })["candidates"]!);
        Assert.Equal(1, cand.GetArrayLength());
        Assert.Equal("T3", cand[0].GetProperty("ticket1").GetString());
        Assert.Equal(16000, cand[0].GetProperty("available_kg").GetDouble());

        Assert.Equal(400, Call("POST", $"/cases/{caseId}/offsets", new { ticket1 = "T3", offset_kg = 5000 }).status);
        Assert.Equal(400, Call("POST", $"/cases/{caseId}/offsets", new { ticket1 = "T1", offset_kg = 100 }).status);
        var afterOffset = Ok("POST", $"/cases/{caseId}/offsets", new { ticket1 = "T3", offset_kg = 4308 });
        var tasks = J(afterOffset["tasks"]!);
        Assert.Equal("system", tasks[1].GetProperty("done_by").GetString());
        Assert.Equal(0, J(afterOffset["case"]!).GetProperty("remaining_kg").GetDouble());

        // auto task can't be ticked manually; manual task closes the case
        Assert.Equal(409, Call("PATCH", $"/cases/{caseId}/tasks/{tasks[1].GetProperty("id").GetInt64()}", new { }).status);
        var closed = Ok("PATCH", $"/cases/{caseId}/tasks/{tasks[0].GetProperty("id").GetInt64()}", new { remark = "ok" });
        Assert.Equal("closed", J(closed["case"]!).GetProperty("status").GetString());

        var tr = Ok("GET", "/trace/T1");
        Assert.Equal(2, J(tr["composites"]!)[0].GetProperty("attempts_list").GetArrayLength());
        Assert.Equal(1, J(tr["cases"]!).GetArrayLength());
    }

    [Fact]
    public void ChangeFinal_CancelsCase_AndTagsWhoChose()
    {
        var cid = ReceiveAndComposite();
        var a1 = J(Ok("POST", $"/composites/{cid}/attempts", FailAttempt(8))["attempts"]!)[0].GetProperty("id").GetInt64();
        var pass = new { test_source = "external_lab", ext_lab = "Lab A", values = new { al2o3 = 10.5 }, param_verdicts = new { al2o3 = "pass", fe = "n/a" }, verdict = "pass", key_param = "al2o3", key_value = 10.5, key_min = 10.0 };
        var a2 = J(Ok("POST", $"/composites/{cid}/attempts", pass)["attempts"]!)[1].GetProperty("id").GetInt64();
        var fin1 = Ok("PUT", $"/composites/{cid}/final", new { attempt_id = a1, task_template = Tasks });
        var caseId = J(fin1["opened_case"]!).GetProperty("id").GetInt64();
        Assert.Equal("นักวิทย์ ทดสอบ", J(fin1["composite"]!).GetProperty("finalized_by").GetString());
        Assert.Equal("composite", J(fin1["opened_case"]!).GetProperty("scope").GetString());

        var (st, fin) = Call("PUT", $"/composites/{cid}/final", new { attempt_id = a2 }, actor: "หัวหน้า");
        Assert.Equal(200, st);
        Assert.Equal("pass", J(fin["composite"]!).GetProperty("verdict").GetString());
        Assert.Equal("หัวหน้า", J(fin["composite"]!).GetProperty("finalized_by").GetString());
        Assert.Null(fin["opened_case"]);
        Assert.Equal(caseId, (long)fin["cancelled_case_id"]!);
        Assert.Equal("cancelled", J(Ok("GET", $"/cases/{caseId}")["case"]!).GetProperty("status").GetString());
        // supplier COA is not accepted for new attempts any more
        Assert.Equal(400, Call("POST", $"/composites/{cid}/attempts", new { test_source = "supplier_coa", verdict = "pass" }).status);
    }

    [Fact]
    public void TargetOverride_AndMemo()
    {
        var cid = ReceiveAndComposite();
        // Fe fails, key param passes → suggested 0, auto task ticked immediately
        var att = new { test_source = "inhouse", values = new { al2o3 = 10.5, fe = 0.1 }, param_verdicts = new { al2o3 = "pass", fe = "fail" }, verdict = "fail", key_param = "al2o3", key_value = 10.5, key_min = 10.0 };
        var a1 = J(Ok("POST", $"/composites/{cid}/attempts", att)["attempts"]!)[0].GetProperty("id").GetInt64();
        var oc = J(Ok("PUT", $"/composites/{cid}/final", new { attempt_id = a1, task_template = Tasks })["opened_case"]!);
        Assert.Equal(0, oc.GetProperty("suggested_kg").GetDouble());
        var caseId = oc.GetProperty("id").GetInt64();

        Assert.Equal(200, Call("PATCH", $"/cases/{caseId}", new { target_kg = 1000 }).status); // reason optional
        var t = Ok("PATCH", $"/cases/{caseId}", new { target_kg = 1000, override_reason = "ตกลงกับผู้ขาย" });
        Assert.Equal(JsonValueKind.Null, J(t["tasks"]!)[1].GetProperty("done_at").ValueKind);

        var q = new Dictionary<string, string> { ["chemical"] = "PACL", ["from"] = "2026-09-01", ["to"] = "2026-09-30" };
        var pv = Ok("GET", "/memos/preview", query: q);
        Assert.Equal(2L, pv["n_samples"]);
        Assert.Equal(1L, pv["m_analyzed"]);
        Ok("POST", "/memos", new { doc_no = "สคบฝผม 1/2569", chemical = "PACL", from = "2026-09-01", to = "2026-09-30" });
        Assert.Equal(409, Call("POST", "/memos", new { doc_no = "สคบฝผม 1/2569", chemical = "PACL", from = "2026-09-01", to = "2026-09-30" }).status);
        Assert.Equal(400, Call("POST", "/memos", new { doc_no = "สคบฝผม 2/2569", chemical = "PACL", from = "2026-09-01", to = "2026-09-30" }).status);
    }

    // ── reversible workflow: lower steps editable until final; every undo needs a reason ──

    [Fact]
    public void Attempts_EditableUntilFinal_LateBottleNeedsNewMix()
    {
        Ok("PUT", "/bottles", new { items = new[] { new { ticket1 = "T1", status = "received" } } });
        var cid = Mix("T1");
        var a1 = J(Ok("POST", $"/composites/{cid}/attempts", FailAttempt(8))["attempts"]!)[0].GetProperty("id").GetInt64();

        Assert.Equal(200, Call("PUT", $"/composites/{cid}/attempts/{a1}", FailAttempt(8.5)).status); // reason optional
        var edited = Ok("PUT", $"/composites/{cid}/attempts/{a1}", new
        {
            test_source = "inhouse", values = new { al2o3 = 8.5 }, param_verdicts = new { al2o3 = "fail" }, verdict = "fail",
            key_param = "al2o3", key_value = 8.5, key_min = 10.0, reason = "พิมพ์ผิด",
        });
        var att = J(edited["attempts"]!)[0];
        Assert.Equal(8.5, att.GetProperty("values").GetProperty("al2o3").GetDouble());
        Assert.Equal(Ts, att.GetProperty("updated_at").GetString());

        // a late bottle is not mixed automatically; an analysed composite keeps its bottles → mix again
        Ok("PUT", "/bottles", new { items = new[] { new { ticket1 = "T2", status = "received" } } });
        Assert.Equal(1, J(Ok("GET", $"/composites/{cid}")["composite"]!).GetProperty("n_bottles").GetInt32());
        Assert.Equal(409, Call("PUT", $"/composites/{cid}", new { tickets = new[] { "T1", "T2" }, reason = "ขวดมาช้า" }).status);
        var c2 = J(Ok("POST", "/composites", new { date = "2026-09-26", chemical = "PACL", company = "05", tickets = new[] { "T1", "T2" } })["composite"]!);
        Assert.Equal(2, c2.GetProperty("seq").GetInt32());
        Assert.Equal(2, c2.GetProperty("n_bottles").GetInt32());

        var a2 = J(Ok("POST", $"/composites/{cid}/attempts", FailAttempt(9))["attempts"]!)[1].GetProperty("id").GetInt64();
        Assert.Equal(1, J(Ok("DELETE", $"/composites/{cid}/attempts/{a2}", new { reason = "ตัวอย่างผิด" })["attempts"]!).GetArrayLength());
        var next = J(Ok("POST", $"/composites/{cid}/attempts", FailAttempt(7))["attempts"]!);
        Assert.Equal(3, next[1].GetProperty("attempt_no").GetInt32()); // numbering skips the deleted #2

        Ok("PUT", $"/composites/{cid}/final", new { attempt_id = a1, task_template = Tasks });
        Assert.Equal(409, Call("PUT", $"/composites/{cid}/attempts/{a1}", new { test_source = "inhouse", verdict = "fail", reason = "x" }).status);
        Assert.Equal(409, Call("DELETE", $"/composites/{cid}/attempts/{a1}", new { reason = "x" }).status);
    }

    [Fact]
    public void VoidOffset_ReopensCase_ThenUnsetFinalCancelsIt()
    {
        var cid = ReceiveAndComposite();
        var a1 = J(Ok("POST", $"/composites/{cid}/attempts", FailAttempt(8.5))["attempts"]!)[0].GetProperty("id").GetInt64();
        var caseId = J(Ok("PUT", $"/composites/{cid}/final", new { attempt_id = a1, task_template = Tasks })["opened_case"]!).GetProperty("id").GetInt64();
        var off = Ok("POST", $"/cases/{caseId}/offsets", new { ticket1 = "T3", offset_kg = 4308 });
        var tasks = J(off["tasks"]!);
        Ok("PATCH", $"/cases/{caseId}/tasks/{tasks[0].GetProperty("id").GetInt64()}", new { });
        var offsetId = J(off["offsets"]!)[0].GetProperty("id").GetInt64();

        Assert.Equal(409, Call("DELETE", $"/composites/{cid}/final", new { reason = "x" }).status); // offset still applied

        var voided = Ok("POST", $"/cases/{caseId}/offsets/{offsetId}/void", new { reason = "ตัดผิดเที่ยว" });
        var vc = J(voided["case"]!);
        Assert.Equal("open", vc.GetProperty("status").GetString());
        Assert.Equal(4308, vc.GetProperty("remaining_kg").GetDouble());
        Assert.Equal(JsonValueKind.Null, J(voided["tasks"]!)[1].GetProperty("done_at").ValueKind);
        Assert.Equal(Ts, J(voided["offsets"]!)[0].GetProperty("voided_at").GetString());
        Assert.Equal(409, Call("POST", $"/cases/{caseId}/offsets/{offsetId}/void", new { reason = "x" }).status);
        // the trip is available again for offsets
        var cand = J(Ok("GET", "/offset-candidates", query: new() { ["case_id"] = caseId.ToString() })["candidates"]!);
        Assert.Equal(16000, cand[0].GetProperty("available_kg").GetDouble());

        var undone = Ok("DELETE", $"/composites/{cid}/final", new { reason = "เลือกผลผิด" });
        Assert.Equal("pending", J(undone["composite"]!).GetProperty("verdict").GetString());
        Assert.Equal(caseId, (long)undone["cancelled_case_id"]!);
        Assert.Null(undone["case"]);
        Assert.Equal("cancelled", J(Ok("GET", $"/cases/{caseId}")["case"]!).GetProperty("status").GetString());

        // unlocked again, but the composite has results → its bottles can't be dropped until it is deleted
        Assert.Equal(409, Call("PUT", "/bottles", new { items = new[] { new { ticket1 = "T2", status = "not_received" } }, reason = "ขวดแตก" }).status);
        var fresh = Mix("T1", "T2");
        Ok("DELETE", $"/composites/{cid}", new { reason = "ผสมใหม่" });
        // the fresh mix has no results → T2 is taken out of it when marked not received
        Ok("PUT", "/bottles", new { items = new[] { new { ticket1 = "T2", status = "not_received" } }, reason = "ขวดแตก" });
        var f = J(Ok("GET", $"/composites/{fresh}")["composite"]!);
        Assert.Equal(1, f.GetProperty("n_bottles").GetInt32());
        Assert.Equal(1, J(Ok("GET", "/composites", query: new() { ["date"] = "2026-09-26" })["composites"]!).GetArrayLength()); // deleted one hidden
    }

    [Fact]
    public void VoidMemo_ReleasesComposites_AndPipelineReportsStage()
    {
        var cid = ReceiveAndComposite();
        var pass = new { test_source = "external_lab", values = new { al2o3 = 10.5 }, param_verdicts = new { al2o3 = "pass" }, verdict = "pass", key_param = "al2o3", key_value = 10.5, key_min = 10.0 };
        var a1 = J(Ok("POST", $"/composites/{cid}/attempts", pass)["attempts"]!)[0].GetProperty("id").GetInt64();
        Ok("PUT", $"/composites/{cid}/final", new { attempt_id = a1, task_template = Tasks });
        var memoId = J(Ok("POST", "/memos", new { doc_no = "สคบฝผม 1/2569", chemical = "PACL", from = "2026-09-01", to = "2026-09-30" })["memo"]!).GetProperty("id").GetInt64();

        var q = new Dictionary<string, string> { ["from"] = "2026-09-26", ["to"] = "2026-09-27" };
        var groups = J(Ok("GET", "/pipeline", query: q)["groups"]!);
        Assert.Equal(2, groups.GetArrayLength()); // 27/09 first (desc), then 26/09
        var g26 = groups[1];
        Assert.Equal("2026-09-26", g26.GetProperty("date").GetString());
        Assert.Equal(2, g26.GetProperty("received").GetInt32());
        Assert.Equal("สคบฝผม 1/2569", g26.GetProperty("composites")[0].GetProperty("memo_doc_no").GetString());
        Assert.Equal(0, g26.GetProperty("unmixed").GetInt32());
        Assert.Equal(0, groups[0].GetProperty("composites").GetArrayLength());

        Assert.Equal(409, Call("DELETE", $"/composites/{cid}/final", new { reason = "x" }).status); // memo first
        var v = Ok("POST", $"/memos/{memoId}/void", new { reason = "ผิดงวด" });
        Assert.Equal("void", J(v["memo"]!).GetProperty("status").GetString());
        Assert.Equal(409, Call("POST", $"/memos/{memoId}/void", new { reason = "x" }).status);
        Assert.Equal(JsonValueKind.Null, J(Ok("GET", $"/composites/{cid}")["composite"]!).GetProperty("memo_id").ValueKind);
        // old number stays taken; a new number re-issues the released sample
        Assert.Equal(409, Call("POST", "/memos", new { doc_no = "สคบฝผม 1/2569", chemical = "PACL", from = "2026-09-01", to = "2026-09-30" }).status);
        Ok("POST", "/memos", new { doc_no = "สคบฝผม 2/2569", chemical = "PACL", from = "2026-09-01", to = "2026-09-30" });
    }

    [Fact]
    public void Writes_RequireActor_AndRollBack()
    {
        Assert.Equal(400, Call("PUT", "/bottles", new { items = new[] { new { ticket1 = "T1", status = "received" } } }, actor: null).status);
        // second item invalid → whole batch rolled back
        Assert.Equal(400, Call("PUT", "/bottles", new { items = new[] { new { ticket1 = "T1", status = "received" }, new { ticket1 = "NOPE", status = "received" } } }).status);
        var g = J(Ok("GET", "/bottles", query: new() { ["date"] = "2026-09-26" })["groups"]!)[0];
        Assert.Equal(2, g.GetProperty("pending").GetInt32());
        Assert.Equal(404, Call("GET", "/nope").status);
    }

    // ── re-design 27/10: receive ≠ mix, many composites, final per composite, ext lab, case scope, memo selection ──

    [Fact]
    public void Mix_ManyOverlapping_CaseScopeAndNoDoubleCompensation()
    {
        Ok("PUT", "/bottles", new { items = new[] { new { ticket1 = "T1", status = "received" }, new { ticket1 = "T2", status = "received" } } });
        Assert.Equal(0, J(Ok("GET", "/bottles", query: new() { ["date"] = "2026-09-26" })["groups"]!)[0].GetProperty("composites").GetArrayLength());
        Assert.Equal(400, Call("POST", "/composites", new { date = "2026-09-26", chemical = "PACL", company = "05", tickets = Array.Empty<string>() }).status);
        Assert.Equal(400, Call("POST", "/composites", new { date = "2026-09-26", chemical = "PACL", company = "05", tickets = new[] { "T3" } }).status); // other day
        var c1 = Mix("T1");
        var c2 = Mix("T1", "T2");
        var row = J(Ok("GET", "/bottles", query: new() { ["date"] = "2026-09-26" })["groups"]!)[0].GetProperty("rows")[0];
        Assert.Equal(2, row.GetProperty("bottle").GetProperty("composite_ids").GetArrayLength());

        var a1 = J(Ok("POST", $"/composites/{c1}/attempts", FailAttempt(8))["attempts"]!)[0].GetProperty("id").GetInt64();
        Assert.Equal(400, Call("PUT", $"/composites/{c1}/final", new { attempt_id = a1, case_scope = "custom", case_tickets = Array.Empty<string>(), task_template = Tasks }).status);
        Assert.Equal(400, Call("PUT", $"/composites/{c1}/final", new { attempt_id = a1, case_scope = "custom", case_tickets = new[] { "T3" }, task_template = Tasks }).status);
        var oc = J(Ok("PUT", $"/composites/{c1}/final", new { attempt_id = a1, case_scope = "day", task_template = Tasks })["opened_case"]!);
        Assert.Equal(2, oc.GetProperty("n_tickets").GetInt32());         // whole day, not just T1
        Assert.Equal(5744, oc.GetProperty("suggested_kg").GetDouble()); // (14115 + 14605) × 0.2

        // composite #2 fails too: its trips are already in case #1
        var a2 = J(Ok("POST", $"/composites/{c2}/attempts", FailAttempt(9))["attempts"]!)[0].GetProperty("id").GetInt64();
        Assert.Equal(409, Call("PUT", $"/composites/{c2}/final", new { attempt_id = a2, task_template = Tasks }).status);
        // narrow case #1 to T1 (change final with custom scope) → #2 can take T2
        var a1b = J(Ok("POST", $"/composites/{c1}/attempts", FailAttempt(8))["attempts"]!)[1].GetProperty("id").GetInt64();
        Ok("PUT", $"/composites/{c1}/final", new { attempt_id = a1b, reason = "เฉพาะคันแรก", case_scope = "custom", case_tickets = new[] { "T1" }, task_template = Tasks });
        var oc2 = J(Ok("PUT", $"/composites/{c2}/final", new { attempt_id = a2, case_scope = "custom", case_tickets = new[] { "T2" }, task_template = Tasks })["opened_case"]!);
        Assert.Equal("custom", oc2.GetProperty("scope").GetString());
        Assert.Equal(1, oc2.GetProperty("n_tickets").GetInt32());
    }

    [Fact]
    public void ExternalLab_SendResultCancel()
    {
        var cid = ReceiveAndComposite();
        Assert.Equal(400, Call("POST", $"/composites/{cid}/ext-sends", new { }).status);
        var sid = J(Ok("POST", $"/composites/{cid}/ext-sends", new { lab_name = "Lab ABC" })["ext_sends"]!)[0].GetProperty("id").GetInt64();
        var q = new Dictionary<string, string> { ["status"] = "sent", ["from"] = "2026-09-27", ["to"] = "2026-09-27" };
        var sends = J(Ok("GET", "/ext-sends", query: q)["sends"]!);
        Assert.Equal(1, sends.GetArrayLength());
        Assert.Equal(1, sends[0].GetProperty("composite").GetProperty("seq").GetInt32());
        Assert.Equal(1, J(Ok("GET", "/pipeline", query: new() { ["from"] = "2026-09-26", ["to"] = "2026-09-26" })["groups"]!)[0]
            .GetProperty("composites")[0].GetProperty("ext_pending").GetInt32());

        var res = new { values = new { al2o3 = 10.5 }, param_verdicts = new { al2o3 = "pass" }, verdict = "pass", key_param = "al2o3", key_value = 10.5, key_min = 10.0, ext_report_no = "R-1" };
        var send = J(Ok("POST", $"/ext-sends/{sid}/result", res)["send"]!);
        Assert.Equal("resulted", send.GetProperty("status").GetString());
        Assert.Equal(409, Call("POST", $"/ext-sends/{sid}/result", res).status);
        var att = J(Ok("GET", $"/composites/{cid}")["attempts"]!)[0];
        Assert.Equal("external_lab", att.GetProperty("test_source").GetString());
        Assert.Equal("Lab ABC", att.GetProperty("ext_lab").GetString());
        Assert.Equal("R-1", att.GetProperty("ext_report_no").GetString());

        var sid2 = J(Ok("POST", $"/composites/{cid}/ext-sends", new { lab_name = "Lab B" })["ext_sends"]!)[1].GetProperty("id").GetInt64();
        Assert.Equal("cancelled", J(Ok("POST", $"/ext-sends/{sid2}/cancel", new { reason = "ส่งผิด" })["send"]!).GetProperty("status").GetString());
        // deleting a composite cancels what is still out
        var c2 = Mix("T1");
        Ok("POST", $"/composites/{c2}/ext-sends", new { lab_name = "Lab C" });
        Ok("DELETE", $"/composites/{c2}", new { reason = "ผสมผิด" });
        Assert.Equal(0, J(Ok("GET", "/ext-sends", query: new() { ["status"] = "sent" })["sends"]!).GetArrayLength());
        Assert.Equal(3, J(Ok("POST", "/composites", new { date = "2026-09-26", chemical = "PACL", company = "05", tickets = new[] { "T2" } })["composite"]!).GetProperty("seq").GetInt32());
    }

    [Fact]
    public void Memo_SelectComposites()
    {
        Ok("PUT", "/bottles", new { items = new[] { new { ticket1 = "T1", status = "received" }, new { ticket1 = "T2", status = "received" } } });
        var pass = new { test_source = "inhouse", values = new { al2o3 = 10.5 }, param_verdicts = new { al2o3 = "pass" }, verdict = "pass", key_param = "al2o3", key_value = 10.5, key_min = 10.0 };
        var ids = new[] { Mix("T1"), Mix("T2"), Mix("T1", "T2") };
        foreach (var id in ids.Take(2))
        {
            var a = J(Ok("POST", $"/composites/{id}/attempts", pass)["attempts"]!)[0].GetProperty("id").GetInt64();
            Ok("PUT", $"/composites/{id}/final", new { attempt_id = a, task_template = Tasks });
        }
        var q = new Dictionary<string, string> { ["chemical"] = "PACL", ["from"] = "2026-09-26", ["to"] = "2026-09-26" };
        var pv = Ok("GET", "/memos/preview", query: q);
        Assert.Equal(2, J(pv["rows"]!).GetArrayLength());
        Assert.Equal(1L, pv["pending_final"]);
        Assert.Equal(400, Call("POST", "/memos", new { doc_no = "M1", chemical = "PACL", from = "2026-09-26", to = "2026-09-26", composite_ids = new[] { ids[2] } }).status);
        var m = Ok("POST", "/memos", new { doc_no = "M1", chemical = "PACL", from = "2026-09-26", to = "2026-09-26", composite_ids = new[] { ids[1] } });
        Assert.Equal(1L, J(m["memo"]!).GetProperty("m_analyzed").GetInt64());
        var left = J(Ok("GET", "/memos/preview", query: q)["rows"]!);
        Assert.Equal(1, left.GetArrayLength());
        Assert.Equal(ids[0], left[0].GetProperty("composite_id").GetInt64());
        Assert.Equal(409, Call("POST", $"/composites/{ids[1]}/attempts", pass).status);
    }

    [Fact]
    public void Migration_FromSingleCompositePerGroup()
    {
        // chemlab.db as deployed before 27/10: UNIQUE(sample_date, chemical, company) + LAB_BOTTLE.composite_id
        using (var conn = new SqliteConnection($"Data Source={_lab};Pooling=False"))
        {
            conn.Open();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                CREATE TABLE LAB_BOTTLE (ticket1 TEXT PRIMARY KEY, dayin TEXT NOT NULL, chemical TEXT NOT NULL, company TEXT NOT NULL,
                  status TEXT NOT NULL CHECK (status IN ('received','not_received')), remark TEXT, composite_id INTEGER,
                  received_by TEXT, received_at TEXT, updated_by TEXT, updated_at TEXT);
                CREATE TABLE LAB_COMPOSITE (id INTEGER PRIMARY KEY AUTOINCREMENT, sample_date TEXT NOT NULL, chemical TEXT NOT NULL, company TEXT NOT NULL,
                  n_bottles INTEGER NOT NULL DEFAULT 0, test_source TEXT, final_attempt_id INTEGER, verdict TEXT NOT NULL DEFAULT 'pending',
                  memo_id INTEGER, created_by TEXT, created_at TEXT, UNIQUE (sample_date, chemical, company));
                CREATE TABLE LAB_AUDIT (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, user TEXT, entity TEXT NOT NULL, entity_id TEXT NOT NULL,
                  action TEXT NOT NULL, before_json TEXT, after_json TEXT, reason TEXT);
                INSERT INTO LAB_COMPOSITE (id, sample_date, chemical, company, n_bottles, final_attempt_id, verdict, created_by, created_at)
                  VALUES (7, '2026-09-26', 'PACL', '05', 2, 3, 'pass', 'old', '2026-09-26');
                INSERT INTO LAB_BOTTLE VALUES ('T1','2026-09-26','PACL','05','received',NULL,7,'old','x','old','x');
                INSERT INTO LAB_BOTTLE VALUES ('T2','2026-09-26','PACL','05','received',NULL,7,'old','x','old','x');
                INSERT INTO LAB_AUDIT (ts, user, entity, entity_id, action) VALUES ('2026-09-26T12:00', 'ผู้เลือก final', 'composite', '7', 'final');
                """;
            cmd.ExecuteNonQuery();
        }
        var c = J(Ok("GET", "/composites/7")["composite"]!);
        Assert.Equal(1, c.GetProperty("seq").GetInt32());
        Assert.Equal(2, c.GetProperty("tickets").GetArrayLength());
        Assert.Equal("ผู้เลือก final", c.GetProperty("finalized_by").GetString());
        // UNIQUE gone → a second composite of the same group; ids continue
        var c2 = J(Ok("POST", "/composites", new { date = "2026-09-26", chemical = "PACL", company = "05", tickets = new[] { "T1" } })["composite"]!);
        Assert.Equal(8, c2.GetProperty("id").GetInt64());
        Assert.Equal(2, c2.GetProperty("seq").GetInt32());
        // runs once: reopening keeps memberships
        Assert.Equal(2, J(Ok("GET", "/composites/7")["composite"]!).GetProperty("tickets").GetArrayLength());
    }

    // ── 02/12: contract details checked against LabVenture Ruby 755ac42 (routes/chemLab.js callBackend) ──

    private List<(string entity, string action, string? user, string? reason, string ts)> Audit()
    {
        var outp = new List<(string, string, string?, string?, string)>();
        using var conn = new SqliteConnection($"Data Source={_lab};Mode=ReadOnly;Pooling=False");
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT entity, action, user, reason, ts FROM LAB_AUDIT ORDER BY id";
        using var rd = cmd.ExecuteReader();
        while (rd.Read())
            outp.Add((rd.GetString(0), rd.GetString(1), rd.IsDBNull(2) ? null : rd.GetString(2), rd.IsDBNull(3) ? null : rd.GetString(3), rd.GetString(4)));
        return outp;
    }

    [Fact]
    public void Undo_Reasons_AreKeptInAudit_WithActorAndProxyTs()
    {
        var cid = ReceiveAndComposite();
        var a1 = J(Ok("POST", $"/composites/{cid}/attempts", FailAttempt(8))["attempts"]!)[0].GetProperty("id").GetInt64();
        var a2 = J(Ok("POST", $"/composites/{cid}/attempts", FailAttempt(8.5))["attempts"]!)[1].GetProperty("id").GetInt64();
        Ok("PUT", $"/composites/{cid}/attempts/{a1}", new { test_source = "inhouse", values = new { al2o3 = 8.1 }, param_verdicts = new { al2o3 = "fail" }, verdict = "fail", reason = "พิมพ์ผิด" });
        Ok("DELETE", $"/composites/{cid}/attempts/{a2}", new { reason = "ตัวอย่างผิด" });
        Ok("PUT", $"/composites/{cid}/final", new { attempt_id = a1, task_template = Tasks });
        Ok("DELETE", $"/composites/{cid}/final", new { reason = "เลือกผลผิด" });
        Ok("DELETE", $"/composites/{cid}/attempts/{a1}");   // reason optional (§4.2)

        var audit = Audit();
        foreach (var why in new[] { "พิมพ์ผิด", "ตัวอย่างผิด", "เลือกผลผิด" })
            Assert.Contains(audit, x => x.reason == why);
        Assert.All(audit, x => Assert.Equal("นักวิทย์ ทดสอบ", x.user)); // actor from the proxy, not the machine
        Assert.All(audit, x => Assert.Equal(Ts, x.ts));                // ts from the proxy, not Uroboros' clock
        Assert.Contains(audit, x => x.entity == "attempt" && x.reason == null);
    }

    [Fact]
    public void LabTables_OnlyInChemlabDb_NeverInChemDb()
    {
        var cid = ReceiveAndComposite();
        Ok("POST", $"/composites/{cid}/attempts", FailAttempt(8));

        static List<string> LabTables(string db)
        {
            using var conn = new SqliteConnection($"Data Source={db};Mode=ReadOnly;Pooling=False");
            conn.Open();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'LAB\\_%' ESCAPE '\\'";
            using var rd = cmd.ExecuteReader();
            var l = new List<string>();
            while (rd.Read()) l.Add(rd.GetString(0));
            return l;
        }
        SqliteConnection.ClearAllPools();
        Assert.Empty(LabTables(_chem));
        Assert.Contains("LAB_COMPOSITE", LabTables(_lab));
        Assert.Contains("LAB_AUDIT", LabTables(_lab));

        // production path: chemlab.db beside Uroboros.exe — not data.db (replaced from Drive) or chem.db (file-swapped)
        Assert.Equal("chemlab.db", Path.GetFileName(ChemLabHandlers.LabDbPath));
        Assert.Equal(Path.GetFullPath(AppContext.BaseDirectory), Path.GetFullPath(Path.GetDirectoryName(ChemLabHandlers.LabDbPath)! + Path.DirectorySeparatorChar));
    }

    [Fact]
    public void ResolveActorTs_BodyActorObject_FromProxy()
    {
        // callBackend body = { ...body, actor: {name, role, bypass}, ts }
        var body = JsonSerializer.SerializeToElement(new { reason = "x", actor = new { name = "สมชาย ใจดี", role = "scientist", bypass = false }, ts = "2026-12-02T09:15:00.000+07:00" });
        var (actor, ts) = ChemLabHandlers.ResolveActorTs(body, Uri.EscapeDataString("คนอื่น"), "2026-01-01T00:00:00+07:00", DateTime.UtcNow);
        Assert.Equal("สมชาย ใจดี", actor);
        Assert.Equal("2026-12-02T09:15:00.000+07:00", ts);
    }

    [Fact]
    public void ResolveActorTs_HeaderFallback_ForGet_AndClockLast()
    {
        // GET has no body: X-LabVenture-Actor = encodeURIComponent(name)
        var (actor, ts) = ChemLabHandlers.ResolveActorTs(default, Uri.EscapeDataString("สมหญิง รักงาน"), "2026-12-02T10:00:00.000+07:00", DateTime.UtcNow);
        Assert.Equal("สมหญิง รักงาน", actor);
        Assert.Equal("2026-12-02T10:00:00.000+07:00", ts);

        // actor: null in body (not logged in) + empty header → null → writes get 400
        var nobody = JsonSerializer.SerializeToElement(new { actor = (object?)null });
        var r = ChemLabHandlers.ResolveActorTs(nobody, "", null, new DateTime(2026, 12, 2, 3, 4, 5, 678, DateTimeKind.Utc));
        Assert.Null(r.Actor);
        Assert.Equal("2026-12-02T10:04:05.678+07:00", r.Ts);   // Thai time, Gregorian/ISO

        // Buddhist-calendar machine culture must not leak into the fallback ts
        var old = System.Globalization.CultureInfo.CurrentCulture;
        try
        {
            System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo("th-TH");
            Assert.StartsWith("2026-12-02T", ChemLabHandlers.ResolveActorTs(default, null, null, new DateTime(2026, 12, 2, 3, 0, 0, DateTimeKind.Utc)).Ts);
        }
        finally { System.Globalization.CultureInfo.CurrentCulture = old; }
    }
}
