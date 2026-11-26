using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using Uroboros;
using Xunit;

// Fixtures follow the RAW samples in handoff/Aquadat2/SOP_Aquadat2_Read_Write_Remark.docx §2.3.
public class Aquadat2TransReaderTests
{
    // Two grid rows (00:00 carried from yesterday, 02:00 today) WITHOUT the outer brackets, as the API sends it.
    private const string VarData =
        "[{\"value\":\"00:00\", \"bgColor\":\"time_series\"}, " +
        "{\"value\":\"4.40\",\"_eid\":1 ,\"_id\":1, \"_time\":\"00:00\", \"created_dtm\": \"22/11/2569 17:38:48\", \"className\":\"yesterday\"}, " +
        "{\"value\":\"100\",\"_eid\":3 ,\"_id\":5, \"_time\":\"00:00\", \"className\":\"yesterday\"}], " +
        "[{\"value\":\"02:00\", \"bgColor\":\"time_series\"}, " +
        "{\"value\":\"4.40\",\"_eid\":1 ,\"_id\":1, \"_time\":\"02:00\", \"className\":\"\"}, " +
        "{\"value\":\"\",\"_eid\":2 ,\"_id\":2, \"_time\":\"02:00\"}, " +
        "{\"value\":\"100\",\"_eid\":3 ,\"_id\":5, \"_time\":\"02:00\"}], " +
        "[{\"value\":\"24:00\", \"bgColor\":\"time_series\"}, " +
        "{\"value\":\"4.36\",\"_eid\":1 ,\"_id\":1, \"_time\":\"24:00\"}]";

    private static readonly DateTime Day = new(2026, 11, 23);

    [Fact]
    public void Flatten_drops_time_column_empty_cells_and_yesterday_by_default()
    {
        var seen = new HashSet<string>();
        var rows = Aquadat2TransReader.FlattenGrid(VarData, Day, "RWS", 2, emitYesterdayAs2400: false, seen);

        Assert.Equal(3, rows.Count);
        Assert.DoesNotContain(rows, r => (string)r["trans_time"]! == "00:00");
        Assert.All(rows, r =>
        {
            Assert.Equal("RWS", r["trans_type"]);
            Assert.Equal("2", r["plant_id"]);
            Assert.Equal("2026-11-23", r["trans_dtm"]);
        });
        var r5 = rows.Single(r => (string)r["configparam_id"]! == "5");
        Assert.Equal("02:00", r5["trans_time"]);
        Assert.Equal("100", r5["trans_value"]);
        Assert.Contains(rows, r => (string)r["trans_time"]! == "24:00" && (string)r["trans_value"]! == "4.36");

        // configparam 2 has no value yet but is still learned as part of the pattern
        Assert.Equal(new HashSet<string> { "1", "2", "5" }, seen);
    }

    [Fact]
    public void Yesterday_cell_becomes_previous_day_2400_when_requested()
    {
        var rows = Aquadat2TransReader.FlattenGrid(VarData, Day, "RWS", 2, emitYesterdayAs2400: true);
        var prev = rows.Where(r => (string)r["trans_dtm"]! == "2026-11-22").ToList();
        Assert.Equal(2, prev.Count);
        Assert.All(prev, r => Assert.Equal("24:00", r["trans_time"]));

        // and the logical-day filter used by the DB write maps it to today 00:00
        Assert.True(AquadatFastCli.AquadatFastQuery.TryParseLogicalTs("2026-11-22", "24:00", out var ts));
        Assert.Equal(new DateTime(2026, 11, 23, 0, 0, 0), ts);
    }

    [Fact]
    public void VarData_already_wrapped_is_accepted()
    {
        var rows = Aquadat2TransReader.FlattenGrid("[" + VarData + "]", Day, "RWS", 2, false);
        Assert.Equal(3, rows.Count);
    }

    [Fact]
    public void Dedup_keeps_first_by_day_cfg_time()
    {
        var a = Aquadat2TransReader.FlattenGrid(VarData, Day, "RWS", 2, false);
        var b = Aquadat2TransReader.FlattenGrid(VarData, Day, "RWS", 2, false); // same cfg in a second pattern
        Assert.Equal(3, Aquadat2TransReader.Dedup(a.Concat(b)).Count);
    }

    [Fact]
    public void Column_cfg_ids_are_collected()
    {
        const string columns = "{ \"readOnly\": true},{\"readOnly\": true, \"configparam_id\": \"1\", \"type\": \"numeric\"},{\"configparam_id\": \"3\"}";
        var set = new HashSet<string>();
        Aquadat2TransReader.CollectColumnCfgIds(columns, set);
        Assert.Equal(new HashSet<string> { "1", "3" }, set);
    }

    [Fact]
    public void Nested_body_matches_sop_and_is_gregorian()
    {
        var body = Aquadat2TransReader.BuildNestedBody(20, new DateTime(2026, 11, 23));
        Assert.Equal("{\"patternId\":\"20\",\"transDate\":\"2026-11-23\",\"dayshiftId\":\"0\",\"shapeId\":\"\",\"includeDatasPattern\":true}", body);
    }

    [Fact]
    public void Patterns_filtered_fields_parsed()
    {
        const string json = "[{\"patternId\":348,\"patternName\":\"FLOW RPS1 (Formula)\",\"transType\":\"RWS\",\"stationId\":13,\"isFormula\":true}," +
                            "{\"patternId\":20,\"patternName\":\"FLOW RPS1\",\"transType\":\"rws\",\"stationId\":13,\"isFormula\":false}]";
        using var doc = JsonDocument.Parse(json);
        var ps = Aquadat2TransReader.ParsePatterns(doc.RootElement);
        Assert.Equal(2, ps.Count);
        Assert.True(ps[0].IsFormula);
        Assert.Equal("RWS", ps[1].TransType);
        Assert.Equal(20, ps[1].PatternId);
    }

    [Fact]
    public void Empty_transType_inherits_station_dominant_type()
    {
        var ps = new List<Aquadat2TransReader.PatternInfo>
        {
            new(559, "BACTERIA", "", 20, false),
            new(561, "ION", "QWS", 20, false),
            new(556, "Test 4 HR.", "QWS", 20, false),
            new(345, "MH Report", "CDS", 20, false),
        };
        var r = Aquadat2TransReader.InheritStationType(ps);
        Assert.Equal("QWS", r.Single(p => p.PatternId == 559).TransType);
        Assert.Equal("CDS", r.Single(p => p.PatternId == 345).TransType); // explicit type kept
    }

    [Theory]
    [InlineData(200, "{\"data\":[],\"success\":false,\"message\":\"x\",\"messageCode\":500}")]
    [InlineData(200, "{\"data\":[]}")]
    [InlineData(400, "{\"type\":\"x\",\"title\":\"bad\",\"status\":400}")]
    [InlineData(200, "<html>")]
    public void Envelope_requires_http_2xx_and_success_true(int status, string body)
    {
        Assert.Throws<InvalidOperationException>(() => Aquadat2TransReader.ParseEnvelope("/r", status, body));
    }

    [Fact]
    public void Envelope_success_returns_data()
    {
        var d = Aquadat2TransReader.ParseEnvelope("/r", 200, "{\"data\":[{\"stationId\":13}],\"success\":true,\"messageCode\":0}");
        Assert.Equal(JsonValueKind.Array, d.ValueKind);
        Assert.Equal(13, d[0].GetProperty("stationId").GetInt32());
    }
}
