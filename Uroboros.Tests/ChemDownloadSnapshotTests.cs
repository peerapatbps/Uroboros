using System;
using System.IO;
using System.Text;
using Uroboros;
using Xunit;
using State = Uroboros.ChemDownloadModule.LocalSnapshotState;

// MDB_download.refresh skip decision must come from our own snapshot files,
// never from config.ini (another program wrote download_mdb_timestamp there → endless skip).
public sealed class ChemDownloadSnapshotTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "uro_chemdl_" + Guid.NewGuid().ToString("N"));
    private string Media => Path.Combine(_root, MdbReaderSafe.MediaFolderName);

    public ChemDownloadSnapshotTests() => Directory.CreateDirectory(Media);

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch { /* ignore */ }
    }

    private void WriteSnapshot(string stamp, int bytes = 16)
        => File.WriteAllBytes(Path.Combine(Media, $"chem_{stamp}.db"), new byte[bytes]);

    private void PointTo(string fileName)
        => File.WriteAllText(Path.Combine(Media, "chem.current.txt"), fileName, new UTF8Encoding(true));

    [Fact]
    public void Missing_When_No_Snapshot_For_Drive_Stamp()
    {
        WriteSnapshot("20261105_073418");
        PointTo("chem_20261105_073418.db");

        Assert.Equal(State.Missing, ChemDownloadModule.CheckLocalSnapshot(_root, "20261112_062600"));
    }

    [Fact]
    public void Active_When_Pointer_Names_The_Drive_Stamp()
    {
        WriteSnapshot("20261112_062600");
        PointTo("chem_20261112_062600.db");

        Assert.Equal(State.Active, ChemDownloadModule.CheckLocalSnapshot(_root, "20261112_062600"));
    }

    [Fact]
    public void PresentNotActive_When_File_Exists_But_Pointer_Is_Older()
    {
        WriteSnapshot("20261105_073418");
        WriteSnapshot("20261112_062600");
        PointTo("chem_20261105_073418.db");

        Assert.Equal(State.PresentNotActive, ChemDownloadModule.CheckLocalSnapshot(_root, "20261112_062600"));
    }

    [Fact]
    public void Same_Time_Of_Day_On_Different_Date_Is_Not_Skipped()
    {
        // old logic compared HH:mm only → 07:34 on 5 Nov would have matched 07:34 on 12 Nov
        WriteSnapshot("20261105_073418");
        PointTo("chem_20261105_073418.db");

        Assert.Equal(State.Missing, ChemDownloadModule.CheckLocalSnapshot(_root, "20261112_073418"));
    }

    [Fact]
    public void Empty_Snapshot_File_Counts_As_Missing()
    {
        WriteSnapshot("20261112_062600", bytes: 0);
        PointTo("chem_20261112_062600.db");

        Assert.Equal(State.Missing, ChemDownloadModule.CheckLocalSnapshot(_root, "20261112_062600"));
    }

    [Fact]
    public void Ini_Timestamp_Is_Ignored()
    {
        // reproduce deploy state: ini claims 06:26 already downloaded, but media still on 5 Nov
        Directory.CreateDirectory(Path.Combine(_root, "config_"));
        File.WriteAllText(Path.Combine(_root, "config_", "config.ini"),
            "[Production]\r\ndownload_mdb_timestamp=2026-11-12 06:26\r\n", new UTF8Encoding(true));
        WriteSnapshot("20261105_073418");
        PointTo("chem_20261105_073418.db");

        Assert.Equal(State.Missing, ChemDownloadModule.CheckLocalSnapshot(_root, "20261112_062600"));
    }
}
