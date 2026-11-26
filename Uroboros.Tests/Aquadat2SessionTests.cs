using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Uroboros;
using Xunit;

// SOP_Aquadat2_Read_Write_Remark.docx — token renewal (HTTP 401 / messageCode 401,402,407)
// and Pitfalls "AD lockout: login once per round, use the refresh token instead of re-login".
public class Aquadat2SessionTests
{
    private sealed class FakeHandler : HttpMessageHandler
    {
        private readonly Func<HttpRequestMessage, HttpResponseMessage> _f;
        public readonly List<string> Paths = new();
        public FakeHandler(Func<HttpRequestMessage, HttpResponseMessage> f) => _f = f;
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct)
        {
            Paths.Add(r.RequestUri!.AbsolutePath);
            return Task.FromResult(_f(r));
        }
    }

    private static HttpResponseMessage Json(HttpStatusCode code, string body) =>
        new(code) { Content = new StringContent(body, System.Text.Encoding.UTF8, "application/json") };

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized, "", true)]
    [InlineData(HttpStatusCode.OK, "{\"data\":null,\"success\":false,\"messageCode\":401}", true)]
    [InlineData(HttpStatusCode.OK, "{\"data\":null,\"success\":false,\"messageCode\":402}", true)]
    [InlineData(HttpStatusCode.OK, "{\"data\":null,\"success\":false,\"messageCode\":\"407\"}", true)]
    [InlineData(HttpStatusCode.OK, "{\"data\":[],\"success\":true,\"messageCode\":0}", false)]
    [InlineData(HttpStatusCode.OK, "a,b,c", false)]
    public void NeedsRefresh_follows_sop_codes(HttpStatusCode status, string body, bool expected) =>
        Assert.Equal(expected, Aquadat2Session.NeedsRefresh(status, body));

    [Fact]
    public async Task Refresh_success_retries_and_keeps_shared_session()
    {
        int calls = 0;
        var h = new FakeHandler(r =>
        {
            if (r.RequestUri!.AbsolutePath.EndsWith("verify-refresh-token"))
                return Json(HttpStatusCode.OK, "{\"data\":{\"token\":\"new\",\"refreshToken\":\"r2\"},\"success\":true}");
            return ++calls == 1
                ? Json(HttpStatusCode.Unauthorized, "")
                : Json(HttpStatusCode.OK, "{\"data\":[],\"success\":true,\"messageCode\":0}");
        });
        var s = Aquadat2Session.CreateForTest(h, "old", "r1", asShared: true);
        try
        {
            var (status, _) = await s.PostJsonAsync("/apibackend", "/api/Mis/PMisStationList", "{}");
            Assert.Equal(HttpStatusCode.OK, status);
            Assert.Equal("new", s.AccessToken);
            Assert.Equal("r2", s.RefreshToken);
            Assert.True(s.IsShared);
        }
        finally { Aquadat2Session.InvalidateShared(); }
    }

    [Fact]
    public async Task Refresh_failure_drops_shared_session_so_next_tick_logs_in_again()
    {
        var h = new FakeHandler(r => r.RequestUri!.AbsolutePath.EndsWith("verify-refresh-token")
            ? Json(HttpStatusCode.Unauthorized, "")
            : Json(HttpStatusCode.Unauthorized, ""));
        var s = Aquadat2Session.CreateForTest(h, "expired", "dead", asShared: true);
        try
        {
            Assert.True(s.IsShared);
            var (status, _) = await s.PostJsonAsync("/apibackend", "/api/Trans/PTransRemPatternList", "{}");
            Assert.Equal(HttpStatusCode.Unauthorized, status);
            Assert.False(s.IsShared);
            // one data call, one refresh, no retry of the data call after a failed refresh
            Assert.Equal(2, h.Paths.Count);
        }
        finally { Aquadat2Session.InvalidateShared(); }
    }

    [Fact]
    public void InvalidateShared_with_stale_instance_leaves_newer_session()
    {
        var h = new FakeHandler(_ => Json(HttpStatusCode.OK, "{}"));
        var oldS = Aquadat2Session.CreateForTest(h, "a", null, asShared: true);
        var newS = Aquadat2Session.CreateForTest(h, "b", null, asShared: true);
        try
        {
            Aquadat2Session.InvalidateShared(oldS);
            Assert.True(newS.IsShared);
        }
        finally { Aquadat2Session.InvalidateShared(); }
    }

    [Theory]
    [InlineData(null, 9, 1)]   // SOP default: one attempt with the stored password
    [InlineData("3", 9, 3)]    // explicit opt-in to walk part of the rotation set
    [InlineData("20", 9, 9)]   // never more than the closed candidate set
    [InlineData("0", 9, 1)]    // invalid → default
    [InlineData(null, 0, 1)]
    public void Engine_login_attempts_default_to_one(string? env, int candidates, int expected)
    {
        var prev = Environment.GetEnvironmentVariable("AQ2_MAX_TRIES");
        try
        {
            Environment.SetEnvironmentVariable("AQ2_MAX_TRIES", env);
            Assert.Equal(expected, Aquadat2LoginProbe.EngineMaxTries(candidates));
        }
        finally { Environment.SetEnvironmentVariable("AQ2_MAX_TRIES", prev); }
    }

    [Theory]
    [InlineData(null, null, Aquadat2LoginProbe.LoginMethod.Rest)]     // Sapphire default
    [InlineData(null, "ADFS", Aquadat2LoginProbe.LoginMethod.Adfs)]
    [InlineData(null, "saml", Aquadat2LoginProbe.LoginMethod.Adfs)]
    [InlineData("rest", "ADFS", Aquadat2LoginProbe.LoginMethod.Rest)] // env wins over ini
    [InlineData("adfs", "REST", Aquadat2LoginProbe.LoginMethod.Adfs)]
    public void Login_method_resolution(string? env, string? ini, Aquadat2LoginProbe.LoginMethod expected)
        => Assert.Equal(expected, Aquadat2LoginProbe.ResolveLoginMethod(env, ini));
}
