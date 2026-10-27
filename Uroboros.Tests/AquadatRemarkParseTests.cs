using System.Collections.Generic;
using Uroboros;
using Xunit;

/// <summary>
/// CDS chlorine remarks after the supplier change: cylinder IDs are now letter codes
/// (TI051, "TK 081", K147, P183) instead of 4-5 digit numbers. Samples are from Aquadat history.
/// </summary>
public sealed class AquadatRemarkParseTests
{
    private static Dictionary<string, List<string>> Parse(string desc)
        => AquadatRemarkHelper.ParseRemarkDescription(desc).Values;

    [Fact]
    public void RecAndRet_WithCommaSeparatedIds()
    {
        var v = Parse("8.15 ส่งคลอรีน|รับคลอรีน 7 ท่อ หมายเลข TI051, TJ031, TH025, TP102, TP186, TS082, TS148|คืนคลอรีน 7 ท่อ หมายเลข TJ010, TK155, TP065, TH047, TL104, TS029, TJ004");

        Assert.Equal(new[] { "TI051", "TJ031", "TH025", "TP102", "TP186", "TS082", "TS148" }, v["Rec"]);
        Assert.Equal(new[] { "TJ010", "TK155", "TP065", "TH047", "TL104", "TS029", "TJ004" }, v["Ret"]);
        Assert.Empty(v["Unl"]);
        Assert.Empty(v["Tiu"]);
    }

    [Fact]
    public void TiuAndUnl_WithDashPrefix()
    {
        var v = Parse("09.00น. ยกคลอลีน Line B|ขึ้น - TS046 TJ042 TH008 TP206 TP151 TP133|ลง - TS029 TL104 TH047 TP065 TK155 TJ010");

        Assert.Equal(new[] { "TS046", "TJ042", "TH008", "TP206", "TP151", "TP133" }, v["Tiu"]);
        Assert.Equal(new[] { "TS029", "TL104", "TH047", "TP065", "TK155", "TJ010" }, v["Unl"]);
    }

    [Fact]
    public void SupplierDelivery_AndEmptyReturn()
    {
        var v = Parse("07.00น. บ. มาส่งคลอรีน7ท่อ TJ017,TJ024,TH008,TP133,TP151,TP206,TS045|-----------ท่อเปล่ากลับ7ท่อ TH020,TH017,TP157,TJ006,TR052,TK154,TH014");

        Assert.Equal(7, v["Rec"].Count);
        Assert.Equal("TJ017", v["Rec"][0]);
        Assert.Equal(new[] { "TH020", "TH017", "TP157", "TJ006", "TR052", "TK154", "TH014" }, v["Ret"]);
    }

    [Fact]
    public void SpacedIds_AndSendBackCountsAsReturn()
    {
        var v = Parse("8.00 น รับคอรีน  TK 081 TK 126 TK 161 TP 060 TP 069  TP114 TP 132|ส่งกลับ TS 021 TS 148 TS 082 TT051 TK 091 TK 039 TP 097");

        Assert.Equal(new[] { "TK081", "TK126", "TK161", "TP060", "TP069", "TP114", "TP132" }, v["Rec"]);
        Assert.Equal(new[] { "TS021", "TS148", "TS082", "TT051", "TK091", "TK039", "TP097" }, v["Ret"]);
    }

    [Fact]
    public void ShortIdsWithoutT_AreNormalized()
    {
        var v = Parse("09.00 น. ยกคลอรีนโรง1 Line.A ลง 6 หลอด S089 S143 S153 S138 R050 K147|ขึ้น 6หลอด S106 S127 S078 J009 K065 R048");

        Assert.Equal(new[] { "TS089", "TS143", "TS153", "TS138", "TR050", "TK147" }, v["Unl"]);
        Assert.Equal(new[] { "TS106", "TS127", "TS078", "TJ009", "TK065", "TR048" }, v["Tiu"]);
    }

    [Fact]
    public void PPrefixedShortIds_AndTypos()
    {
        // "ขึ่น" typo, P081 = TP081, PR044 = TR044
        var v = Parse("10.00น.ยกคลอรีน Line B ขึ่น H013,H052,P081,P160,J015,P054|----------------------- ลง P092,R044,P152,P158,I025,P055");
        Assert.Equal(new[] { "TH013", "TH052", "TP081", "TP160", "TJ015", "TP054" }, v["Tiu"]);
        Assert.Equal(new[] { "TP092", "TR044", "TP152", "TP158", "TI025", "TP055" }, v["Unl"]);

        var r = Parse("สงคืน|ส่งคืน  7 หลอด TP005 TI025 TP158 TP152 PR044 TP094 TS083");
        Assert.Contains("TR044", r["Ret"]);
        Assert.Empty(r["Rec"]); // "ส่งคืน" must not count as delivery
    }

    [Fact]
    public void LowercaseIds_PlainSendIsDelivery()
    {
        var v = Parse("ส่ง tk071 tp076 tp070 tp072 tp171 tp183 ts047");
        Assert.Equal(new[] { "TK071", "TP076", "TP070", "TP072", "TP171", "TP183", "TS047" }, v["Rec"]);
    }

    [Fact]
    public void SlashSeparated_RecInAndSendBack()
    {
        var v = Parse("คลอรีน รับเข้า 7 : TH051/TK039/TK091/TK045/TR051/TS103/TS136|           ส่งคืน 7 : TK111/TP083/TJ011/TJ029/TP121/TP177/TH036");
        Assert.Equal(7, v["Rec"].Count);
        Assert.Equal(7, v["Ret"].Count);
        Assert.Equal("TH036", v["Ret"][6]);
    }

    [Fact]
    public void NonChlorineNotes_ProduceNothing()
    {
        var v = Parse("14.00 น. รับ Polymer ลงโรง1  จำนวน 15 ถุง 375 kg. |08.00 น.  ยก Polymer เติมลง 2 ถุง|(2) ท่อ Pacl phase 2 คาดว่าตัน flush แล้ว ไม่ดีขึ้น|20.00น. 9/10/2569 |ลงค่าสต็อกPolymer10โมงไว้ที่ (โรง1)=375KG");
        Assert.All(v.Values, list => Assert.Empty(list));
    }

    [Fact]
    public void NightShiftWord_IsNotReturn()
    {
        Assert.Null(AquadatRemarkHelper.ClassifyRemarkLine("กะกลางคืน ตรวจรอบ TK101"));
    }

    [Fact]
    public void DuplicateIdsInSameType_AreCountedOnce()
    {
        var v = Parse("รับ TK058 TP057|รับหลอดเต็ม TK058 TP066");
        Assert.Equal(new[] { "TK058", "TP057", "TP066" }, v["Rec"]);
    }

    [Fact]
    public void BareLift_FollowedByLiftUp_IsUnload()
    {
        // 24/10: these IDs were returned on 25/10, so they were taken down
        var v = Parse("8.30 น ยกคอรีน TH 051 TP 097 TK 039 TK 091 TS 021  TS 148|ยกขึ้น TP 095 TH 006 TP 066 TS 079 TK 137 TP 138 ");

        Assert.Equal(new[] { "TH051", "TP097", "TK039", "TK091", "TS021", "TS148" }, v["Unl"]);
        Assert.Equal(6, v["Tiu"].Count);
        Assert.Empty(v["Rec"]);
    }

    [Fact]
    public void BareLift_FollowedBySendBack_IsDelivery()
    {
        // 9/10 08:00: these IDs were lifted up at 08:30, so they had just arrived
        var v = Parse("8.00 น ยกคอรีน 7 ท่อ TH 021 TK 117 TK 153 TP 070 TP 097 TP168|ส่งกลับ 7 ท่อ TS 103 TS 102 TS 136 TS 023 TK 091 TP 101 TS 055|8.30 น ยกคอรีน ลง TJ 011 TP 083 TS 047  TK 101 TP 103 TK 111 |ยกขึ้น TP168 TK 153 TP 070 TK 117 TH 021 TP 060|");

        Assert.Equal(new[] { "TH021", "TK117", "TK153", "TP070", "TP097", "TP168" }, v["Rec"]);
        Assert.Equal(7, v["Ret"].Count);
        Assert.Equal(new[] { "TJ011", "TP083", "TS047", "TK101", "TP103", "TK111" }, v["Unl"]);
        Assert.Equal(6, v["Tiu"].Count);
    }

    [Fact]
    public void BareLift_HeaderWithoutIds_StillSkipped()
    {
        var v = Parse("9.30 ยกคลอรีนไลน์ A|ยกขึ้น 6 ท่อ หมายเลข TP055,TI025, TP158, TP152, TR044, TP092");
        Assert.Empty(v["Unl"]);
        Assert.Equal(6, v["Tiu"].Count);
    }

    [Fact]
    public void OnlyLiftUp_GetsDummyUnloadOfSameCount()
    {
        var p = AquadatRemarkHelper.ParseRemarkDescription("09.00น. ยกคลอรีน Line B ขึ้น J004,P183,P171,H011,K090,P066");
        AquadatRemarkHelper.FillMissingUnload(p);

        Assert.Equal(new[] { "ZZ100", "ZZ101", "ZZ102", "ZZ103", "ZZ104", "ZZ105" }, p.Values["Unl"]);
        Assert.Equal(6, p.Values["Tiu"].Count);
    }

    [Fact]
    public void RealUnload_IsNotReplacedByDummy()
    {
        var p = AquadatRemarkHelper.ParseRemarkDescription("ขึ้น - TS046 TJ042|ลง - TS029");
        AquadatRemarkHelper.FillMissingUnload(p);

        Assert.Equal(new[] { "TS029" }, p.Values["Unl"]);
    }

    [Fact]
    public void NoLiftUp_NoDummy()
    {
        var p = AquadatRemarkHelper.ParseRemarkDescription("รับ TK058 TP057|คืน TP060");
        AquadatRemarkHelper.FillMissingUnload(p);

        Assert.Empty(p.Values["Unl"]);
    }

    [Fact]
    public void DummyId_IsNeverParsedFromText()
    {
        Assert.Empty(AquadatRemarkHelper.ExtractCylinderIds("ลง ZZ100 ZZ101"));
    }

    [Fact]
    public void OldFourDigitFormat_StillWorks()
    {
        var v = Parse("รับ 5819 5820|คืน 1234");
        Assert.Equal(new[] { "5819", "5820" }, v["Rec"]);
        Assert.Equal(new[] { "1234" }, v["Ret"]);
    }
}
