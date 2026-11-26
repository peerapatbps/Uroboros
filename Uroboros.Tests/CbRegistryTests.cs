#nullable enable
using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Uroboros;
using Xunit;

namespace Uroboros.Tests
{
    public sealed class CbRegistryTests : IDisposable
    {
        private readonly string _db;
        private readonly CbRegistryStore _store;
        private readonly string _sample;

        public CbRegistryTests()
        {
            _db = Path.Combine(Path.GetTempPath(), "cb_registry_test_" + Guid.NewGuid().ToString("N") + ".db");
            var cfg = FindConfigDir();
            _store = new CbRegistryStore(_db, cfg);
            _sample = File.ReadAllText(Path.Combine(cfg, "cb_config.json"));
        }

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            foreach (var f in new[] { _db, _db + "-wal", _db + "-shm" })
                try { if (File.Exists(f)) File.Delete(f); } catch { /* temp */ }
        }

        private static string FindConfigDir()
        {
            var bin = Path.Combine(AppContext.BaseDirectory, "config");
            if (File.Exists(Path.Combine(bin, "cb_config.json"))) return bin;
            for (var d = new DirectoryInfo(AppContext.BaseDirectory); d != null; d = d.Parent)
            {
                var p = Path.Combine(d.FullName, "Uroboros", "config");
                if (File.Exists(Path.Combine(p, "cb_config.json"))) return p;
            }
            throw new DirectoryNotFoundException("Uroboros/config not found");
        }

        private static JsonNode Strip(JsonNode n)
        {
            // export omits nulls; normalise both sides the same way
            if (n is JsonObject o)
            {
                foreach (var k in o.Where(kv => kv.Value is null).Select(kv => kv.Key).ToList()) o.Remove(k);
                foreach (var kv in o.ToList()) Strip(kv.Value!);
            }
            else if (n is JsonArray a) foreach (var x in a) if (x != null) Strip(x);
            return n;
        }

        private static string Mutate(string json, Action<JsonObject> f)
        {
            var root = JsonNode.Parse(json)!.AsObject();
            f(root);
            return root.ToJsonString();
        }

        private static string Fmt(CbImportResult r) => string.Join("\n", r.Errors.Select(e => e.Path + ": " + e.Message));

        // ---------------------------------------------------------------- round trip

        [Fact]
        public void Sample_Imports_And_RoundTrips_Equal_UnderThaiCulture()
        {
            var prev = CultureInfo.CurrentCulture;
            var prevUi = CultureInfo.CurrentUICulture;
            try
            {
                CultureInfo.CurrentCulture = CultureInfo.CurrentUICulture = new CultureInfo("th-TH");

                var r = _store.Import(_sample, dryRun: false);
                Assert.True(r.Ok, Fmt(r));
                Assert.False(r.DryRun);
                Assert.Equal(10, r.Counts["cb_slot_type"].Added);
                Assert.Equal(4, r.Counts["cb_param"].Added);

                var exported = _store.ExportJson();
                Assert.True(JsonNode.DeepEquals(Strip(JsonNode.Parse(_sample)!), Strip(JsonNode.Parse(exported)!)),
                    "export differs from imported file:\n" + exported);

                // scale 3600 survives as a number under th-TH
                Assert.Contains("\"scale\": 3600", exported);

                // second pass: import the export → same document, ids unchanged
                var before = _store.Load();
                var r2 = _store.Import(exported, dryRun: false);
                Assert.True(r2.Ok, Fmt(r2));
                Assert.Equal(0, r2.Counts["cb_param"].Added);
                Assert.Equal(4, r2.Counts["cb_param"].Kept);
                var after = _store.Load();
                Assert.Equal(before.Params.Select(p => (p.Id, p.Code)), after.Params.Select(p => (p.Id, p.Code)));
                Assert.Equal(before.Rules.Select(p => (p.Id, p.Code)), after.Rules.Select(p => (p.Id, p.Code)));
                Assert.True(JsonNode.DeepEquals(JsonNode.Parse(exported), JsonNode.Parse(_store.ExportJson())));
            }
            finally
            {
                CultureInfo.CurrentCulture = prev;
                CultureInfo.CurrentUICulture = prevUi;
            }
        }

        [Fact]
        public void Import_Maps_Codes_To_Real_ForeignKeys()
        {
            Assert.True(_store.Import(_sample, false).Ok);
            var s = _store.Load();
            var rw1 = s.Params.Single(p => p.Code == "RW1_flow");
            Assert.Equal("RW1_sp", s.Signals.Single(x => x.Id == rw1.SpSignalId).Code);
            Assert.Equal("RW1_LINES", s.Groups.Single(x => x.Id == rw1.GroupId).Code);
            Assert.Equal("FIFO2_STD", s.Detectors.Single(x => x.Id == rw1.DetectorId).Code);
            Assert.Equal("DEFAULT", s.Rulesets.Single(x => x.Id == rw1.RulesetId).Code);

            var defaultId = s.Rulesets.Single(x => x.Code == "DEFAULT").Id;
            Assert.Equal(new[] { "C0", "C0x", "C7", "C1", "C6", "C2", "C3", "C4", "C8", "C5" },
                s.Rules.Where(r => r.RulesetId == defaultId).OrderBy(r => r.Ord).Select(r => r.Code));

            var tps = s.Params.Single(p => p.Code == "TPS_flow");
            Assert.Null(tps.SpSignalId);

            var fifo = s.Detectors.Single(x => x.Code == "FIFO2_STD");
            using var d = JsonDocument.Parse(fifo.ParamsJson);
            Assert.Equal(3, d.RootElement.GetProperty("k").GetInt32());
            Assert.Equal(29, d.RootElement.GetProperty("window").GetInt32());
            Assert.Equal(2, d.RootElement.GetProperty("for_polls").GetInt32());

            // DB enforces FKs itself (PRAGMA foreign_keys = ON)
            using var c = new SqliteConnection($"Data Source={_db};Foreign Keys=True;Pooling=False");
            c.Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "INSERT INTO cb_signal(code, source_id, role, scale) VALUES ('X', 99999, 'pv', 1)";
            Assert.Throws<SqliteException>(() => cmd.ExecuteNonQuery());
        }

        // ---------------------------------------------------------------- FK errors → rollback

        [Fact]
        public void Missing_Fk_Rejects_Whole_Import_And_Points_At_Path()
        {
            Assert.True(_store.Import(_sample, false).Ok);
            var baseline = _store.ExportJson();

            var bad = Mutate(_sample, root =>
            {
                // a valid change that must NOT land because another row is broken
                root["equipment"]!.AsArray()[0]!["name"] = "CHANGED";
                root["params"]!.AsArray()[0]!["sp_signal"] = "NOPE_sp";
                root["groups"]!.AsArray()[0]!["members"]!.AsArray()[1]!["equipment"] = "GHOST";
                root["signals"]!.AsArray()[0]!["source"] = "SIGMA3"; // tolerance slot, not a value source
            });

            var r = _store.Import(bad, false);
            Assert.False(r.Ok);
            Assert.Contains(r.Errors, e => e.Path == "$.params[0].sp_signal" && e.Message.Contains("NOPE_sp"));
            Assert.Contains(r.Errors, e => e.Path == "$.groups[0].members[1].equipment" && e.Message.Contains("GHOST"));
            Assert.Contains(r.Errors, e => e.Path == "$.signals[0].source" && e.Message.Contains("tolerance"));
            Assert.Equal(baseline, _store.ExportJson());
        }

        [Fact]
        public void Duplicate_Code_And_Scope_Errors_Point_At_Path()
        {
            var bad = Mutate(_sample, root =>
            {
                var eq = root["equipment"]!.AsArray();
                eq.Add(JsonNode.Parse("{\"code\":\"TPS_MAIN\",\"name\":\"dup\",\"kind\":\"line\"}"));
                var p = root["params"]!.AsArray()[2]!.AsObject(); // TPS_flow (equipment scope)
                p["group"] = "RW1_LINES";
                var g = root["params"]!.AsArray()[3]!.AsObject(); // CHEM group param
                g["settle"] = JsonNode.Parse("{\"settle_sec\": 10}");
            });

            var r = _store.Import(bad, false);
            Assert.False(r.Ok);
            Assert.Contains(r.Errors, e => e.Path == "$.equipment[8].code" && e.Message.Contains("duplicate"));
            Assert.Contains(r.Errors, e => e.Path == "$.params[2].group");
            Assert.Contains(r.Errors, e => e.Path == "$.params[3].settle.settle_sec" && e.Message.Contains("swap_window_sec"));
            Assert.Empty(_store.Load().SlotTypes);
        }

        // ---------------------------------------------------------------- schema errors

        [Fact]
        public void Bad_Params_Rejected_By_SlotType_Schema()
        {
            var bad = Mutate(_sample, root =>
            {
                var det = root["detectors"]!.AsArray()[0]!["params"]!.AsObject();
                det["k"] = -1;
                det.Remove("window");
                root["sources"]!.AsArray()[2]!["params"]!["url"] = "ftp://nope";
                root["sinks"]!.AsArray()[0]!["params"]!["colour"] = "red";
            });

            var r = _store.Import(bad, false);
            Assert.False(r.Ok);
            Assert.Contains(r.Errors, e => e.Path == "$.detectors[0].params.k");
            Assert.Contains(r.Errors, e => e.Path == "$.detectors[0].params.window" && e.Message.Contains("required"));
            Assert.Contains(r.Errors, e => e.Path == "$.sources[2].params.url" && e.Message.Contains("pattern"));
            Assert.Contains(r.Errors, e => e.Path == "$.sinks[0].params.colour" && e.Message.Contains("unknown"));
            Assert.Empty(_store.Load().SlotTypes);
        }

        [Fact]
        public void Bad_Document_Shape_Rejected_By_Config_Schema()
        {
            var bad = Mutate(_sample, root =>
            {
                root["bogus"] = 1;
                root["rulesets"]!.AsArray()[0]!["rules"]!.AsArray()[0]!["then"]!["case"] = "explode";
                root["rulesets"]!.AsArray()[0]!["rules"]!.AsArray()[1]!["when"]!["sp_availble"] = false; // typo
                root["signals"]!.AsArray()[0]!["scale"] = "3600";
            });

            var r = _store.Import(bad, false);
            Assert.False(r.Ok);
            Assert.Contains(r.Errors, e => e.Path == "$.bogus" && e.Message.Contains("unknown"));
            Assert.Contains(r.Errors, e => e.Path == "$.rulesets[0].rules[0].then.case");
            Assert.Contains(r.Errors, e => e.Path == "$.rulesets[0].rules[1].when.sp_availble");
            Assert.Contains(r.Errors, e => e.Path == "$.signals[0].scale" && e.Message.Contains("number"));
        }

        [Fact]
        public void Malformed_Json_Rejected()
        {
            var r = _store.Import("{ \"format_version\": 1, ", false);
            Assert.False(r.Ok);
            Assert.Single(r.Errors);
            Assert.Equal("$", r.Errors[0].Path);
        }

        // ---------------------------------------------------------------- dry run

        [Fact]
        public void DryRun_Validates_But_Does_Not_Write()
        {
            var r = _store.Import(_sample, dryRun: true);
            Assert.True(r.Ok, Fmt(r));
            Assert.True(r.DryRun);
            Assert.Equal(4, r.Counts["cb_param"].Added);
            Assert.Empty(_store.Load().Params);

            Assert.True(_store.Import(_sample, false).Ok);
            var baseline = _store.ExportJson();
            var changed = Mutate(_sample, root =>
            {
                root["detectors"]!.AsArray()[0]!["params"]!["k"] = 4;
                root["rulesets"]!.AsArray()[0]!["rules"]!.AsArray().RemoveAt(0);
            });
            var r2 = _store.Import(changed, dryRun: true);
            Assert.True(r2.Ok, Fmt(r2));
            Assert.Equal(1, r2.Counts["cb_rule"].Removed);
            Assert.Equal(baseline, _store.ExportJson());

            var bad = Mutate(_sample, root => root["params"]!.AsArray()[0]!["sink"] = "NOWHERE");
            var r3 = _store.Import(bad, dryRun: true);
            Assert.False(r3.Ok);
            Assert.Contains(r3.Errors, e => e.Path == "$.params[0].sink");
        }

        // ---------------------------------------------------------------- replace semantics

        [Fact]
        public void Reimport_Removes_Missing_Codes_Keeps_Ids_Of_Others()
        {
            Assert.True(_store.Import(_sample, false).Ok);
            var before = _store.Load();

            var smaller = Mutate(_sample, root =>
            {
                var prm = root["params"]!.AsArray();
                prm.RemoveAt(3); // CHEM param
                root["groups"]!.AsArray().RemoveAt(2);
                var sig = root["signals"]!.AsArray();
                for (var i = sig.Count - 1; i >= 0; i--)
                    if (sig[i]!["code"]!.GetValue<string>().StartsWith("CHEM_", StringComparison.Ordinal)) sig.RemoveAt(i);
                var eq = root["equipment"]!.AsArray();
                for (var i = eq.Count - 1; i >= 0; i--)
                    if (eq[i]!["code"]!.GetValue<string>().StartsWith("CHEM_", StringComparison.Ordinal)) eq.RemoveAt(i);
                // re-order DEFAULT: swap C4 and C5 ords
                var rules = root["rulesets"]!.AsArray()[0]!["rules"]!.AsArray();
                rules[7]!["ord"] = 10;
                rules[9]!["ord"] = 8;
            });

            var r = _store.Import(smaller, false);
            Assert.True(r.Ok, Fmt(r));
            Assert.Equal(1, r.Counts["cb_param"].Removed);
            Assert.Equal(3, r.Counts["cb_equipment"].Removed);

            var after = _store.Load();
            Assert.DoesNotContain(after.Equipment, e => e.Code.StartsWith("CHEM_", StringComparison.Ordinal));
            Assert.Equal(before.Params.Where(p => p.Code != "CHEM_DOSE_1_valve").Select(p => p.Id), after.Params.Select(p => p.Id));
            var c5 = after.Rules.Single(x => x.Code == "C5" && x.RulesetId == after.Rulesets.Single(s => s.Code == "DEFAULT").Id);
            Assert.Equal(8, c5.Ord);
            Assert.Equal("C5", before.Rules.Single(x => x.Id == c5.Id).Code); // same row id as before the re-order
        }

        // ---------------------------------------------------------------- validator itself

        [Fact]
        public void JsonSchema_Rejects_Unsupported_Keyword()
        {
            Assert.Throws<FormatException>(() => CbJsonSchema.Parse("{\"type\":\"object\",\"oneOf\":[]}"));
        }

        [Fact]
        public void JsonSchema_Basic_Keywords()
        {
            var s = CbJsonSchema.Parse(@"{
              ""type"": ""object"", ""required"": [""a""], ""additionalProperties"": false,
              ""properties"": {
                ""a"": { ""type"": ""integer"", ""minimum"": 1 },
                ""b"": { ""enum"": [""x"", null] },
                ""c"": { ""$ref"": ""#/$defs/s"" }
              },
              ""$defs"": { ""s"": { ""type"": ""string"", ""minLength"": 2 } }
            }");
            using var ok = JsonDocument.Parse("{\"a\": 2, \"b\": null, \"c\": \"ab\"}");
            Assert.Empty(s.Validate(ok.RootElement));

            using var bad = JsonDocument.Parse("{\"a\": 1.5, \"b\": \"y\", \"c\": \"a\", \"+\": 1}");
            var errs = s.Validate(bad.RootElement);
            Assert.Contains(errs, e => e.Path == "$.a");
            Assert.Contains(errs, e => e.Path == "$.b");
            Assert.Contains(errs, e => e.Path == "$.c");
            Assert.Contains(errs, e => e.Path == "$['+']");
        }
    }
}
