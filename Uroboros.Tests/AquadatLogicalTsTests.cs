using System;
using Uroboros;
using Xunit;

public class AquadatLogicalTsTests
{
    [Theory]
    [InlineData("2026-11-12", "08:00", "2026-11-12 08:00")]
    [InlineData("2026-11-12", "8:00", "2026-11-12 08:00")]
    [InlineData("2026-11-12", "08:00:00", "2026-11-12 08:00")]
    [InlineData("2026-11-12", "24:00", "2026-11-13 00:00")]
    [InlineData("2026-11-12 00:00:00", "23:30", "2026-11-12 23:30")]
    public void Parses_known_shapes(string d, string t, string expected)
    {
        Assert.True(AquadatFastCli.AquadatFastQuery.TryParseLogicalTs(d, t, out var ts));
        Assert.Equal(DateTime.Parse(expected, System.Globalization.CultureInfo.InvariantCulture), ts);
    }

    [Theory]
    [InlineData("2026-11-12", "")]
    [InlineData("2026-11-12", "--")]
    [InlineData("2026-11-12", "25:00")]
    [InlineData("2026-11-12", "12:61")]
    [InlineData("12/11/2026", "08:00")]
    public void Malformed_returns_false_instead_of_throwing(string d, string t)
    {
        Assert.False(AquadatFastCli.AquadatFastQuery.TryParseLogicalTs(d, t, out _));
    }
}
