using Uroboros;
using Xunit;

// Item 4: /health reports LabVenture car_files size + free disk; the probe only reads the folder.
[Collection("env")]
public class LabVentureStorageTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "car_files_test_" + Guid.NewGuid().ToString("N"));

    public void Dispose() { try { Directory.Delete(_dir, true); } catch { } }

    [Fact]
    public void Probe_CountsFilesRecursively_AndReportsDisk()
    {
        Directory.CreateDirectory(Path.Combine(_dir, "car_1", "issue"));
        Directory.CreateDirectory(Path.Combine(_dir, "car_2", "response"));
        File.WriteAllBytes(Path.Combine(_dir, "car_1", "issue", "a.pdf"), new byte[1000]);
        File.WriteAllBytes(Path.Combine(_dir, "car_2", "response", "b.png"), new byte[234]);

        var r = LabVentureStorage.Probe(_dir);

        Assert.True(r.Exists);
        Assert.Equal(2, r.Files);
        Assert.Equal(1234, r.Bytes);
        Assert.NotNull(r.DiskRoot);
        Assert.True(r.DiskFreeBytes > 0);
        Assert.True(r.DiskTotalBytes >= r.DiskFreeBytes);
        Assert.Null(r.Error);
        Assert.Equal(2, Directory.GetFiles(_dir, "*", SearchOption.AllDirectories).Length); // untouched
    }

    [Fact]
    public void Probe_MissingFolder_StillReportsDisk()
    {
        var r = LabVentureStorage.Probe(_dir);
        Assert.False(r.Exists);
        Assert.Equal(0, r.Files);
        Assert.True(r.DiskFreeBytes > 0);
        Assert.False(Directory.Exists(_dir)); // probe never creates it
    }

    [Fact]
    public void CarFilesDir_EnvWins_ElseFullscaleLayout()
    {
        var old = Environment.GetEnvironmentVariable(LabVentureStorage.CarFilesEnv);
        try
        {
            Environment.SetEnvironmentVariable(LabVentureStorage.CarFilesEnv, null);
            var baseDir = Path.Combine(Path.GetTempPath(), "Fullscale_X", "Uroboros_proj");
            Assert.Equal(Path.Combine(Path.GetTempPath(), "Fullscale_X", "DEPLOY_LabVenture", "server", "car_files"),
                         LabVentureStorage.CarFilesDir(baseDir));

            Environment.SetEnvironmentVariable(LabVentureStorage.CarFilesEnv, _dir);
            Assert.Equal(Path.GetFullPath(_dir), LabVentureStorage.CarFilesDir(baseDir));
        }
        finally { Environment.SetEnvironmentVariable(LabVentureStorage.CarFilesEnv, old); }
    }
}
