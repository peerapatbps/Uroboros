#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

namespace Uroboros
{
    /// <summary>
    /// GET /api/wdata?date=YYYY-MM-DD
    /// Returns WDATA rows for the given date, with truck_seq (ordinal per truck within that day
    /// ordered by TMIN ascending) so the caller can match records when the same truck
    /// delivers twice on the same day.
    /// </summary>
    public static class WdataHandlers
    {
        public static async Task HandleWdataAsync(HttpListenerContext hc, EngineContext ctx, CancellationToken ct)
        {
            var resp = hc.Response;

            try
            {
                resp.StatusCode = 200;
                resp.ContentType = "application/json; charset=utf-8";
                resp.Headers["Access-Control-Allow-Origin"] = "*";
                resp.Headers["Cache-Control"] = "no-store";

                var qs = hc.Request.Url?.Query ?? "";
                var parsed = System.Web.HttpUtility.ParseQueryString(qs);
                var date = parsed["date"];

                // default to today (local)
                if (string.IsNullOrWhiteSpace(date))
                    date = DateTime.Now.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

                var dbPath = ResolveChemDbPath();
                if (!File.Exists(dbPath))
                    throw new InvalidOperationException($"chem.db not found: {dbPath}");

                List<WdataRow> rows;
                await using (var conn = new SqliteConnection($"Data Source={dbPath};Mode=ReadOnly;Cache=Shared;Pooling=False;"))
                {
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    rows = await ReadWdataAsync(conn, date, ct).ConfigureAwait(false);
                }

                var payload = new
                {
                    ok = true,
                    date,
                    data = rows,
                    ServerTsLocal = DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)
                };

                await WriteJsonAsync(resp, payload, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                try { ctx.Log.Warn($"[WDATA] /api/wdata error: {ex.Message}"); } catch { }
                WriteJsonError(resp, 500, "wdata_error", ex.Message);
            }
            finally
            {
                try { resp.OutputStream.Close(); } catch { }
            }
        }

        public static void WritePreflight(HttpListenerContext hc)
        {
            try
            {
                var resp = hc.Response;
                resp.StatusCode = 204;
                resp.Headers["Access-Control-Allow-Origin"] = "*";
                resp.Headers["Access-Control-Allow-Methods"] = "GET, OPTIONS";
                resp.Headers["Access-Control-Allow-Headers"] = "Content-Type";
                resp.Headers["Access-Control-Max-Age"] = "86400";
                resp.OutputStream.Close();
            }
            catch { }
        }

        // ── model ──────────────────────────────────────────────────────────

        public sealed class WdataRow
        {
            public string? stat { get; set; }
            public string? truck { get; set; }
            public int truck_seq { get; set; }        // 1-based ordinal per truck per day
            public string? cartype { get; set; }
            public string? company { get; set; }
            public string? product { get; set; }
            public string? product_name { get; set; }
            public string? dayin { get; set; }
            public string? tmin { get; set; }
            public double? w1 { get; set; }
            public string? dayout { get; set; }
            public string? tmout { get; set; }
            public double? w2 { get; set; }
            public double? net { get; set; }          // w1 - w2 (pre-computed for convenience)
        }

        // ── query ──────────────────────────────────────────────────────────

        private static async Task<List<WdataRow>> ReadWdataAsync(
            SqliteConnection conn,
            string date,
            CancellationToken ct)
        {
            var rows = new List<WdataRow>();

            await using var cmd = conn.CreateCommand();
            // Use ROW_NUMBER() to assign truck_seq within each truck on this date,
            // ordered by arrival time (TMIN) so the first delivery = seq 1.
            cmd.CommandText = @"
SELECT
    w.STAT,
    w.TRUCK,
    CAST(ROW_NUMBER() OVER (PARTITION BY w.TRUCK ORDER BY w.TMIN ASC) AS INTEGER) AS truck_seq,
    w.CARTYPE,
    w.COMPANY,
    w.PRODUCT,
    p.NAME AS product_name,
    w.DAYIN,
    w.TMIN,
    w.W1,
    w.DAYOUT,
    w.TMOUT,
    w.W2
FROM WDATA w
LEFT JOIN PRODUCT p ON w.PRODUCT = p.CODE
WHERE w.DAYIN = $date
ORDER BY w.TMIN ASC;";
            cmd.Parameters.AddWithValue("$date", date);

            await using var r = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await r.ReadAsync(ct).ConfigureAwait(false))
            {
                double? w1 = r.IsDBNull(9) ? null : r.GetDouble(9);
                double? w2 = r.IsDBNull(12) ? null : r.GetDouble(12);

                rows.Add(new WdataRow
                {
                    stat = r.IsDBNull(0) ? null : r.GetString(0),
                    truck = r.IsDBNull(1) ? null : r.GetString(1),
                    truck_seq = r.IsDBNull(2) ? 1 : r.GetInt32(2),
                    cartype = r.IsDBNull(3) ? null : r.GetString(3),
                    company = r.IsDBNull(4) ? null : r.GetString(4),
                    product = r.IsDBNull(5) ? null : r.GetString(5),
                    product_name = r.IsDBNull(6) ? null : r.GetString(6),
                    dayin = r.IsDBNull(7) ? null : r.GetString(7),
                    tmin = r.IsDBNull(8) ? null : r.GetString(8),
                    w1 = w1,
                    dayout = r.IsDBNull(10) ? null : r.GetString(10),
                    tmout = r.IsDBNull(11) ? null : r.GetString(11),
                    w2 = w2,
                    net = (w1.HasValue && w2.HasValue) ? w1.Value - w2.Value : null,
                });
            }

            return rows;
        }

        // ── helpers ────────────────────────────────────────────────────────

        private static string ResolveChemDbPath()
        {
            return MdbReaderSafe.ResolveActiveChemDbPath(AppContext.BaseDirectory);
        }

        private static async Task WriteJsonAsync(HttpListenerResponse resp, object payload, CancellationToken ct)
        {
            var json = JsonSerializer.Serialize(payload, new JsonSerializerOptions
            {
                PropertyNamingPolicy = null,
                WriteIndented = false
            });
            var bytes = Encoding.UTF8.GetBytes(json);
            resp.ContentLength64 = bytes.Length;
            await resp.OutputStream.WriteAsync(bytes, 0, bytes.Length, ct).ConfigureAwait(false);
        }

        private static void WriteJsonError(HttpListenerResponse resp, int status, string code, string message)
        {
            try
            {
                resp.StatusCode = status;
                resp.ContentType = "application/json; charset=utf-8";
                resp.Headers["Access-Control-Allow-Origin"] = "*";
                resp.Headers["Cache-Control"] = "no-store";
                var payload = new { ok = false, code, message };
                var json = JsonSerializer.Serialize(payload);
                var bytes = Encoding.UTF8.GetBytes(json);
                resp.ContentLength64 = bytes.Length;
                resp.OutputStream.Write(bytes, 0, bytes.Length);
            }
            catch { }
        }
    }
}
