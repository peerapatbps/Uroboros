#nullable enable
using System;
using System.IO;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    /// <summary>
    /// Connector box registry API (design 07 §3.2):
    ///   GET  /api/cb/config               → whole registry as cb_config.json
    ///   POST /api/cb/config/import[?dry=1] → validate (schema + FK) and replace registry in one transaction
    /// Per-table CRUD comes later.
    /// </summary>
    public static class CbHandlers
    {
        public const string PathConfig = "/api/cb/config";
        public const string PathImport = "/api/cb/config/import";

        private static readonly Lazy<CbRegistryStore> Store = new(() =>
        {
            var s = new CbRegistryStore(MetricsDb.DbPath, CbRegistryStore.DefaultConfigDir);
            s.EnsureSchema();
            return s;
        });

        public static bool IsCbPath(string path)
            => path.Equals(PathConfig, StringComparison.OrdinalIgnoreCase)
            || path.Equals(PathImport, StringComparison.OrdinalIgnoreCase);

        public static async Task HandleAsync(HttpListenerContext hc, string path, CancellationToken ct)
        {
            var req = hc.Request;
            try
            {
                if (req.HttpMethod == "OPTIONS") { WritePreflight(hc); return; }

                if (req.HttpMethod == "GET" && path.Equals(PathConfig, StringComparison.OrdinalIgnoreCase))
                {
                    await WriteAsync(hc, 200, Store.Value.ExportJson(), ct).ConfigureAwait(false);
                    return;
                }

                if (req.HttpMethod == "POST" && path.Equals(PathImport, StringComparison.OrdinalIgnoreCase))
                {
                    var dry = IsTrue(req.QueryString["dry"]);
                    string body;
                    using (var sr = new StreamReader(req.InputStream, req.ContentEncoding ?? Encoding.UTF8))
                        body = await sr.ReadToEndAsync(ct).ConfigureAwait(false);

                    var r = Store.Value.Import(body, dry);
                    var json = JsonSerializer.Serialize(new
                    {
                        ok = r.Ok,
                        dry_run = r.DryRun,
                        errors = r.Errors,
                        counts = r.Counts,
                    }, CbRegistryStore.JsonOpts);
                    await WriteAsync(hc, r.Ok ? 200 : 400, json, ct).ConfigureAwait(false);
                    return;
                }

                await WriteAsync(hc, 405, "{\"ok\":false,\"error\":\"method not allowed\"}", ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                var json = JsonSerializer.Serialize(new { ok = false, error = "cb_error", message = ex.Message });
                try { await WriteAsync(hc, 500, json, ct).ConfigureAwait(false); } catch { /* client gone */ }
            }
        }

        private static bool IsTrue(string? v)
            => v is not null && (v == "1" || v.Equals("true", StringComparison.OrdinalIgnoreCase));

        private static void WritePreflight(HttpListenerContext hc)
        {
            var resp = hc.Response;
            resp.StatusCode = 204;
            Cors(resp);
            resp.Headers["Access-Control-Max-Age"] = "600";
            resp.OutputStream.Close();
        }

        private static void Cors(HttpListenerResponse resp)
        {
            resp.Headers["Access-Control-Allow-Origin"] = "*";
            resp.Headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS";
            resp.Headers["Access-Control-Allow-Headers"] = "Content-Type";
        }

        private static async Task WriteAsync(HttpListenerContext hc, int status, string json, CancellationToken ct)
        {
            var resp = hc.Response;
            Cors(resp);
            resp.StatusCode = status;
            resp.ContentType = "application/json; charset=utf-8";
            resp.Headers["Cache-Control"] = "no-store";
            var bytes = Encoding.UTF8.GetBytes(json);
            resp.ContentLength64 = bytes.Length;
            await resp.OutputStream.WriteAsync(bytes, ct).ConfigureAwait(false);
            resp.OutputStream.Close();
        }
    }
}
