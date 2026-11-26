#nullable enable
using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Uroboros
{
    /// <summary>
    /// HttpListener adapter for the connector box API (all of /api/cb/*). The routes and their JSON live in
    /// <see cref="CbApi"/>; this only moves the request in and the response out.
    /// </summary>
    public static class CbHandlers
    {
        private static readonly Lazy<CbApi> Api = new(() =>
        {
            var reg = new CbRegistryStore(MetricsDb.DbPath, CbRegistryStore.DefaultConfigDir);
            reg.EnsureSchema();
            var rt = new CbRuntimeStore(MetricsDb.DbPath);
            rt.EnsureSchema();
            return new CbApi(reg, rt);
        });

        public static bool IsCbPath(string path) => CbApi.Owns(path);

        public static async Task HandleAsync(HttpListenerContext hc, string path, CancellationToken ct)
        {
            var req = hc.Request;
            try
            {
                if (req.HttpMethod == "OPTIONS") { WritePreflight(hc); return; }

                string? body = null;
                if (req.HasEntityBody)
                {
                    using var sr = new StreamReader(req.InputStream, req.ContentEncoding ?? Encoding.UTF8);
                    body = await sr.ReadToEndAsync(ct).ConfigureAwait(false);
                }

                var query = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var k in req.QueryString.AllKeys)
                    if (k != null) query[k] = req.QueryString[k] ?? "";

                var r = Api.Value.Handle(req.HttpMethod, path, query, body);
                await WriteAsync(hc, r.Status, r.Body, r.Headers, ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                var json = JsonSerializer.Serialize(new { ok = false, error = "cb_error", message = ex.Message });
                try { await WriteAsync(hc, 500, json, null, ct).ConfigureAwait(false); } catch { /* client gone */ }
            }
        }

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
            resp.Headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, DELETE, OPTIONS";
            resp.Headers["Access-Control-Allow-Headers"] = "Content-Type";
            resp.Headers["Access-Control-Expose-Headers"] = "ETag";
        }

        private static async Task WriteAsync(HttpListenerContext hc, int status, string json,
            IReadOnlyDictionary<string, string>? headers, CancellationToken ct)
        {
            var resp = hc.Response;
            Cors(resp);
            resp.StatusCode = status;
            resp.ContentType = "application/json; charset=utf-8";
            resp.Headers["Cache-Control"] = "no-store";
            if (headers != null) foreach (var (k, v) in headers) resp.Headers[k] = v;
            var bytes = Encoding.UTF8.GetBytes(json);
            resp.ContentLength64 = bytes.Length;
            await resp.OutputStream.WriteAsync(bytes, ct).ConfigureAwait(false);
            resp.OutputStream.Close();
        }
    }
}
