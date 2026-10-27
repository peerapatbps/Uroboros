using Uroboros;
using Xunit;

/// <summary>
/// rcv_set.php changed its embedded data from JS literals (x:'..', y:'..') to JSON
/// (const INITIAL_DATASETS = [{"label":..,"data":[{"x":..,"y":0,"_real_x":..}]}]).
/// The old regex matched nothing, so RCV38 was wiped and left empty every refresh.
/// </summary>
public sealed class RcvSeriesParseTests
{
    [Fact]
    public void ParsesInitialDatasetsJson_UsingRealTimestamp()
    {
        const string html = """
            <script>
            const INITIAL_DATASETS = [{"label":"2026-10-03 [today]","borderColor":"#111827","data":[{"x":"2022-01-01 00:00:59","y":0,"_real_x":"2026-10-03 00:00:59"},{"x":"2022-01-01 00:02:00","y":4.5,"_real_x":"2026-10-03 00:02:00"},{"x":"2022-01-01 00:03:00","y":null,"_real_x":"2026-10-03 00:03:00"}]},
              {"label":"2026-10-02","data":[{"x":"2022-01-01 23:59:59","y":"20"}]}];
            const OTHER = [1,2,3];
            </script>
            """;

        var pts = SingleValueDb.ParseRcvInitialDatasets(html);

        Assert.Equal(3, pts.Count);
        Assert.Equal(("2026-10-03 00:00:59", 0d), pts[0]);
        Assert.Equal(("2026-10-03 00:02:00", 4.5d), pts[1]);
        Assert.Equal(("2022-01-01 23:59:59", 20d), pts[2]); // no _real_x -> falls back to x
    }

    [Fact]
    public void LegacyFormat_StillParsed()
    {
        const string html = "data:[{x:'2026-10-03 00:00:59',y:'1.5'},{x:'2026-10-03 00:01:59',y:'null'}]";

        Assert.Empty(SingleValueDb.ParseRcvInitialDatasets(html));
        var pts = SingleValueDb.ParseRcvLegacyPoints(html);

        Assert.Single(pts);
        Assert.Equal(("2026-10-03 00:00:59", 1.5d), pts[0]);
    }
}
