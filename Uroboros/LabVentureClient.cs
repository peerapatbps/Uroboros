#nullable enable
using System;
using System.IO;
using System.Linq;
using System.Net.Http;

namespace Uroboros
{
    /// <summary>
    /// Everything Uroboros needs to call LabVenture (server → server).
    ///
    /// LabVenture's services/apiGate.js answers 401 to every /api/* and /labventure/api/* request unless it is
    /// logged in, carries <c>X-BB-Service-Key</c> = LabVenture's BELLBEAST_SERVICE_KEY, or is in its ALLOW list.
    /// Uroboros has no login, so every call carries the service key when <c>LABVENTURE_SERVICE_KEY</c> is set
    /// (START_FULLSCALE reads it from DEPLOY_LabVenture\server\.env — never put the value in code or config).
    /// Calls that are in ALLOW (daily-report auto-run with X-Auto-Key, loopback eventclass) keep working
    /// without it; the key is what makes the others (e.g. GET /daily-report/saved) pass.
    /// </summary>
    public static class LabVentureClient
    {
        public const string ServiceKeyHeader = "X-BB-Service-Key";
        public const string ServiceKeyEnv = "LABVENTURE_SERVICE_KEY";
        public const string UrlEnv = "LABVENTURE_URL";
        public const string DefaultUrl = "http://localhost:8889";

        /// <summary>LabVenture base URL (direct :8889, not via BellBeast) without trailing slash.</summary>
        public static string BaseUrl =>
            (Environment.GetEnvironmentVariable(UrlEnv) is { Length: > 0 } u ? u : DefaultUrl).Trim().TrimEnd('/');

        /// <summary>Service key from env, or null when not set (never logged).</summary>
        public static string? ServiceKey =>
            Environment.GetEnvironmentVariable(ServiceKeyEnv)?.Trim() is { Length: > 0 } k ? k : null;

        public static bool HasServiceKey => ServiceKey != null;

        /// <summary>New request to LabVenture with the service key header (when configured).</summary>
        public static HttpRequestMessage NewRequest(HttpMethod method, string url)
        {
            var req = new HttpRequestMessage(method, url);
            ApplyServiceKey(req);
            return req;
        }

        public static void ApplyServiceKey(HttpRequestMessage req)
        {
            req.Headers.Remove(ServiceKeyHeader);
            if (ServiceKey is { } k) req.Headers.TryAddWithoutValidation(ServiceKeyHeader, k);
        }
    }

    /// <summary>
    /// LabVenture CAR attachments live in DEPLOY_LabVenture\server\car_files (or LV_CAR_FILES_DIR) next to
    /// labventure.db — /health reports their size and the free space on that drive (up to ~40 MB per CAR).
    /// Uroboros never moves, copies or deletes this folder.
    /// </summary>
    public static class LabVentureStorage
    {
        public const string CarFilesEnv = "LV_CAR_FILES_DIR";

        public sealed record CarFilesInfo(string Path, bool Exists, long Files, long Bytes, string? DiskRoot, long? DiskFreeBytes, long? DiskTotalBytes, string? Error);

        /// <summary>LV_CAR_FILES_DIR, else the Fullscale layout: &lt;Uroboros_proj&gt;\..\DEPLOY_LabVenture\server\car_files.</summary>
        public static string CarFilesDir(string? baseDir = null)
        {
            if (Environment.GetEnvironmentVariable(CarFilesEnv)?.Trim() is { Length: > 0 } d) return System.IO.Path.GetFullPath(d);
            baseDir ??= AppContext.BaseDirectory;
            return System.IO.Path.GetFullPath(System.IO.Path.Combine(baseDir, "..", "DEPLOY_LabVenture", "server", "car_files"));
        }

        public static CarFilesInfo Probe(string dir)
        {
            long files = 0, bytes = 0;
            string? error = null;
            var exists = Directory.Exists(dir);
            if (exists)
            {
                try
                {
                    foreach (var f in new DirectoryInfo(dir).EnumerateFiles("*", new EnumerationOptions { RecurseSubdirectories = true, IgnoreInaccessible = true }))
                    {
                        files++;
                        bytes += f.Length;
                    }
                }
                catch (Exception ex) { error = ex.Message; }
            }

            string? root = null; long? free = null, total = null;
            try
            {
                root = System.IO.Path.GetPathRoot(dir);
                if (!string.IsNullOrEmpty(root))
                {
                    var di = new DriveInfo(root);
                    if (di.IsReady) { free = di.AvailableFreeSpace; total = di.TotalSize; }
                }
            }
            catch (Exception ex) { error ??= ex.Message; }

            return new CarFilesInfo(dir, exists, files, bytes, root, free, total, error);
        }

        // /health is polled; walking the folder every time is not needed
        private static CarFilesInfo? _cached;
        private static DateTime _cachedAtUtc;
        private static readonly object _lock = new();

        public static CarFilesInfo ProbeCached(TimeSpan maxAge)
        {
            lock (_lock)
            {
                if (_cached != null && DateTime.UtcNow - _cachedAtUtc < maxAge) return _cached;
            }
            var r = Probe(CarFilesDir());
            lock (_lock) { _cached = r; _cachedAtUtc = DateTime.UtcNow; }
            return r;
        }
    }
}
