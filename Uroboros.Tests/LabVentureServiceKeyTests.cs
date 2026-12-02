using System.Net.Http;
using Uroboros;
using Xunit;

// LabVenture apiGate: Uroboros calls must carry X-BB-Service-Key from LABVENTURE_SERVICE_KEY (never hardcoded).
[Collection("env")]
public class LabVentureServiceKeyTests
{
    private const string Fake = "test-key-not-real";

    private static string? Header(HttpRequestMessage r) =>
        r.Headers.TryGetValues(LabVentureClient.ServiceKeyHeader, out var v) ? string.Join(",", v) : null;

    [Fact]
    public void AllLabVentureCalls_SendServiceKey_WhenSet()
    {
        var old = Environment.GetEnvironmentVariable(LabVentureClient.ServiceKeyEnv);
        try
        {
            Environment.SetEnvironmentVariable(LabVentureClient.ServiceKeyEnv, Fake);
            using var saved = LabVentureDailyReportTask.SavedRequest("2026-11-30");
            using var run = LabVentureDailyReportTask.AutoRunRequest("2026-11-30", 1, "auto", "tok");
            using var last = LabVentureDailyReportTask.LastRequest("2026-11-30", "auto");
            using var ec = EventClassSyncTask.BuildRequest();
            foreach (var r in new[] { saved, run, last, ec }) Assert.Equal(Fake, Header(r));
            Assert.EndsWith("/labventure/api/daily-report/saved?date=2026-11-30", saved.RequestUri!.ToString());
            Assert.Equal("auto", string.Join(",", run.Headers.GetValues("X-Auto-Key")));
        }
        finally { Environment.SetEnvironmentVariable(LabVentureClient.ServiceKeyEnv, old); }
    }

    [Fact]
    public void NoHeader_WhenKeyNotSet()
    {
        var old = Environment.GetEnvironmentVariable(LabVentureClient.ServiceKeyEnv);
        try
        {
            Environment.SetEnvironmentVariable(LabVentureClient.ServiceKeyEnv, null);
            using var saved = LabVentureDailyReportTask.SavedRequest("2026-11-30");
            Assert.Null(Header(saved));
        }
        finally { Environment.SetEnvironmentVariable(LabVentureClient.ServiceKeyEnv, old); }
    }
}
