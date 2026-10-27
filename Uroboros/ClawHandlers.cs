#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    /// <summary>
    /// Endpoints สำหรับ Claude Code (claw) MCP server
    /// GET /api/claw/summary  — ค่า real-time ทุก stream ใน metrics_current
    /// GET /api/claw/schema   — รายชื่อ param ทั้งหมดแต่ละ stream
    /// </summary>
    public static class ClawHandlers
    {
        private static readonly JsonSerializerOptions _jsonOpt =
            new(JsonSerializerDefaults.Web) { WriteIndented = false };

        // ---- CORS preflight ----
        public static void WritePreflight(HttpListenerContext hc)
        {
            var resp = hc.Response;
            resp.StatusCode = 204;
            resp.Headers["Access-Control-Allow-Origin"] = "*";
            resp.Headers["Access-Control-Allow-Methods"] = "GET, OPTIONS";
            resp.Headers["Access-Control-Allow-Headers"] = "Content-Type";
            resp.Headers["Access-Control-Max-Age"] = "600";
            resp.Headers["Cache-Control"] = "no-store";
            resp.OutputStream.Close();
        }

        // ================================================================
        // GET /api/claw/summary
        // ดึง metrics_current ทุก row → group by stream
        // ================================================================
        public static async Task HandleClawSummaryAsync(
            HttpListenerContext hc, EngineContext ctx, CancellationToken ct)
        {
            var resp = hc.Response;
            try
            {
                resp.StatusCode = 200;
                resp.ContentType = "application/json; charset=utf-8";
                resp.Headers["Access-Control-Allow-Origin"] = "*";
                resp.Headers["Cache-Control"] = "no-store";

                var dbPath = ResolveDbPath();

                var rows = await ReadAllMetricsCurrentAsync(dbPath, ct).ConfigureAwait(false);

                // group by stream (sorted)
                var byStream = new SortedDictionary<string, object>(StringComparer.OrdinalIgnoreCase);
                foreach (var kv in rows)
                    byStream[kv.Key] = kv.Value;

                var payload = new
                {
                    ok = true,
                    serverTsUtc = DateTimeOffset.UtcNow.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                    streams = byStream
                };

                await WriteJsonAsync(resp, payload, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                try { ctx.Log.Warn($"[CLAW] /api/claw/summary error: {ex.Message}"); } catch { }
                WriteJsonError(resp, 500, "claw_summary_error", ex.Message);
            }
            finally
            {
                try { resp.OutputStream.Close(); } catch { }
            }
        }

        // ================================================================
        // GET /api/claw/schema
        // คืน { stream → [param, ...] } เพื่อให้ Claude รู้ว่ามีอะไรบ้าง
        // ================================================================
        public static async Task HandleClawSchemaAsync(
            HttpListenerContext hc, EngineContext ctx, CancellationToken ct)
        {
            var resp = hc.Response;
            try
            {
                resp.StatusCode = 200;
                resp.ContentType = "application/json; charset=utf-8";
                resp.Headers["Access-Control-Allow-Origin"] = "*";
                resp.Headers["Cache-Control"] = "no-store";

                var dbPath = ResolveDbPath();
                var schema = new SortedDictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);

                await using var conn = new SqliteConnection(
                    $"Data Source={dbPath};Mode=ReadOnly;Cache=Shared;");
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = @"
                    SELECT stream, param
                    FROM   metrics_current
                    ORDER  BY stream, param";

                await using var rdr = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await rdr.ReadAsync(ct).ConfigureAwait(false))
                {
                    var stream = rdr.GetString(0);
                    var param  = rdr.GetString(1);
                    if (!schema.TryGetValue(stream, out var list))
                        schema[stream] = list = new List<string>();
                    list.Add(param);
                }

                var payload = new
                {
                    ok = true,
                    serverTsUtc = DateTimeOffset.UtcNow.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                    streams = schema
                };

                await WriteJsonAsync(resp, payload, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                try { ctx.Log.Warn($"[CLAW] /api/claw/schema error: {ex.Message}"); } catch { }
                WriteJsonError(resp, 500, "claw_schema_error", ex.Message);
            }
            finally
            {
                try { resp.OutputStream.Close(); } catch { }
            }
        }

        // ================================================================
        // Private helpers
        // ================================================================

        private static string ResolveDbPath() =>
            System.IO.Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "data.db");

        private static async Task<Dictionary<string, Dictionary<string, object?>>>
            ReadAllMetricsCurrentAsync(string dbPath, CancellationToken ct)
        {
            var result = new Dictionary<string, Dictionary<string, object?>>(
                StringComparer.OrdinalIgnoreCase);

            await using var conn = new SqliteConnection(
                $"Data Source={dbPath};Mode=ReadOnly;Cache=Shared;");
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = @"
                SELECT stream, param, value_real, value_text, unit, ts_utc
                FROM   metrics_current
                ORDER  BY stream, param";

            await using var rdr = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await rdr.ReadAsync(ct).ConfigureAwait(false))
            {
                var stream    = rdr.GetString(0);
                var param     = rdr.GetString(1);
                var valueReal = rdr.IsDBNull(2) ? (double?)null : rdr.GetDouble(2);
                var valueText = rdr.IsDBNull(3) ? null : rdr.GetString(3);
                var unit      = rdr.IsDBNull(4) ? null : rdr.GetString(4);
                var tsUtc     = rdr.IsDBNull(5) ? null : rdr.GetString(5);

                if (!result.TryGetValue(stream, out var streamMap))
                    result[stream] = streamMap = new Dictionary<string, object?>(
                        StringComparer.OrdinalIgnoreCase);

                object? value = valueReal.HasValue ? (object)valueReal.Value : valueText;

                streamMap[param] = unit != null
                    ? (object)new { value, unit, ts_utc = tsUtc }
                    : new { value, ts_utc = tsUtc };
            }

            return result;
        }

        private static async Task WriteJsonAsync(
            HttpListenerResponse resp, object payload, CancellationToken ct)
        {
            var json  = JsonSerializer.Serialize(payload, _jsonOpt);
            var bytes = Encoding.UTF8.GetBytes(json);
            resp.ContentLength64 = bytes.Length;
            await resp.OutputStream.WriteAsync(bytes, 0, bytes.Length, ct)
                .ConfigureAwait(false);
        }

        private static void WriteJsonError(
            HttpListenerResponse resp, int status, string code, string message)
        {
            try
            {
                resp.StatusCode  = status;
                resp.ContentType = "application/json; charset=utf-8";
                resp.Headers["Access-Control-Allow-Origin"] = "*";
                var json  = JsonSerializer.Serialize(new { ok = false, code, message });
                var bytes = Encoding.UTF8.GetBytes(json);
                resp.ContentLength64 = bytes.Length;
                resp.OutputStream.Write(bytes, 0, bytes.Length);
            }
            catch { }
        }
    }
}

