<#
  AquaDAT2 CTS read probe (GET /apidata/api/AqdDataCts/PCts05AquadatData) - READ ONLY.
  Run on the INTERNAL network. Writes everything to kit\results\cts_<timestamp>\ so the
  results can be analysed later from a different network.

  Logs in ONCE (REST /api/Authen/Login, clientType=Mobile). On login failure it writes
  results\LOGIN_FAILED_CTS.flag and every later run stops until you delete that flag
  (protects the account from lockout).

  Credentials (never written to any log): env AQ2_REST_USER / AQ2_REST_PASS, else
  [LOGIN] REST_USERNAME / REST_PASSWORD in media\aquadat2.ini, else prompt.

  Usage:  10_cts_probe.cmd                      (plant 2, rws, yesterday)
          10_cts_probe.cmd -Plant 1 -Types rws,tps -Day 2026-12-06
          10_cts_probe.cmd -SkipPlantSweep -SkipWeek
#>
param(
    [int]$Plant = 2,
    [string]$Types = 'rws',
    [string]$Day = '',
    [int]$DelayMs = 500,
    [string]$Base = 'https://aquadat2.mwa.co.th',
    [string]$IniPath = '',
    [switch]$SkipPlantSweep,
    [switch]$SkipWeek,
    [switch]$SkipRefresh
)

$ErrorActionPreference = 'Stop'
$inv = [System.Globalization.CultureInfo]::InvariantCulture
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
Add-Type -AssemblyName System.Net.Http
Add-Type -AssemblyName System.Web.Extensions

$AllTypes = 'rws,cds,cws,fws,tps,dps,qws'
$CtsRoute = '/apidata/api/AqdDataCts/PCts05AquadatData'
$Base = $Base.TrimEnd('/')

# ---------------------------------------------------------------- output
$resultsRoot = Join-Path $PSScriptRoot 'results'
$flag = Join-Path $resultsRoot 'LOGIN_FAILED_CTS.flag'
if (Test-Path $flag) {
    Write-Host "STOP: $flag exists (previous login failed). Fix credentials, delete the flag, run again." -ForegroundColor Red
    exit 2
}
$stamp = (Get-Date).ToString('yyyyMMdd_HHmmss', $inv)
$out = Join-Path $resultsRoot "cts_$stamp"
New-Item -ItemType Directory -Force -Path $out | Out-Null
$logFile = Join-Path $out 'log.txt'
$summaryFile = Join-Path $out 'summary.tsv'
$utf8 = New-Object System.Text.UTF8Encoding($false)

function Log([string]$m) {
    $line = (Get-Date).ToString('HH:mm:ss', $inv) + '  ' + $m
    Write-Host $line
    [IO.File]::AppendAllText($logFile, $line + "`r`n", $utf8)
}
function Mask([string]$s) {
    if ([string]::IsNullOrEmpty($s)) { return '(empty)' }
    if ($s.Length -le 12) { return '***(' + $s.Length + ')' }
    return $s.Substring(0, 6) + '...' + $s.Substring($s.Length - 4) + '(' + $s.Length + ')'
}
$json = New-Object System.Web.Script.Serialization.JavaScriptSerializer
$json.MaxJsonLength = [int]::MaxValue
$json.RecursionLimit = 1000
function FromJson([string]$s) { return $json.DeserializeObject($s) }
function ToJson($o) { return $json.Serialize($o) }
function D([datetime]$d) { return $d.ToString('yyyy-MM-dd', $inv) }   # Gregorian even on a Thai-calendar machine

[IO.File]::AppendAllText($summaryFile, "test`tstatus`tms`tbytes`trows`tnote`r`n", $utf8)
function Summ($test, $res, $rows, $note) {
    [IO.File]::AppendAllText($summaryFile, "$test`t$($res.Status)`t$($res.Ms)`t$($res.Bytes)`t$rows`t$note`r`n", $utf8)
}

# ---------------------------------------------------------------- http
$handler = New-Object System.Net.Http.HttpClientHandler
$handler.AutomaticDecompression = [System.Net.DecompressionMethods]::GZip -bor [System.Net.DecompressionMethods]::Deflate
$http = New-Object System.Net.Http.HttpClient($handler)
$http.Timeout = [TimeSpan]::FromSeconds(180)

function Send([string]$method, [string]$url, [string]$body, [string]$token) {
    $req = New-Object System.Net.Http.HttpRequestMessage((New-Object System.Net.Http.HttpMethod($method)), $url)
    $req.Headers.Accept.ParseAdd('application/json')
    if ($token) { $req.Headers.Authorization = New-Object System.Net.Http.Headers.AuthenticationHeaderValue('Bearer', $token) }
    if ($null -ne $body) { $req.Content = New-Object System.Net.Http.StringContent($body, [Text.Encoding]::UTF8, 'application/json') }
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $r = [pscustomobject]@{ Method = $method; Url = $url; Status = -1; Ms = 0; Bytes = 0; Body = ''; Headers = ''; Error = '' }
    try {
        $resp = $http.SendAsync($req).GetAwaiter().GetResult()
        $bytes = $resp.Content.ReadAsByteArrayAsync().GetAwaiter().GetResult()
        $r.Status = [int]$resp.StatusCode
        $r.Bytes = $bytes.Length
        $r.Body = [Text.Encoding]::UTF8.GetString($bytes)
        $h = @()
        foreach ($kv in $resp.Headers) { $h += ($kv.Key + ': ' + ($kv.Value -join ', ')) }
        foreach ($kv in $resp.Content.Headers) { $h += ($kv.Key + ': ' + ($kv.Value -join ', ')) }
        $r.Headers = $h -join "`r`n"
    } catch {
        $e = $_.Exception
        while ($e.InnerException) { $e = $e.InnerException }
        $r.Error = $e.GetType().Name + ': ' + $e.Message
    }
    $r.Ms = $sw.ElapsedMilliseconds
    return $r
}
function SaveRaw([string]$name, $res, [string]$reqBodyForLog) {
    $txt = "$($res.Method) $($res.Url)`r`n"
    if ($reqBodyForLog) { $txt += "request body: $reqBodyForLog`r`n" }
    $txt += "status: $($res.Status)  ms: $($res.Ms)  bytes: $($res.Bytes)`r`n"
    if ($res.Error) { $txt += "error: $($res.Error)`r`n" }
    $txt += "--- headers`r`n$($res.Headers)`r`n--- body`r`n$($res.Body)`r`n"
    [IO.File]::WriteAllText((Join-Path $out "$name.txt"), $txt, $utf8)
}
function Pause-Gently { if ($DelayMs -gt 0) { Start-Sleep -Milliseconds $DelayMs } }

function CtsUrl([int]$plant, [string]$types, [string]$begin, [string]$end) {
    return "$Base$CtsRoute" + '?v_plant_id=' + $plant + '&v_trans_type=' + [Uri]::EscapeDataString($types) +
           '&v_date_begin=' + $begin + '&v_date_end=' + $end
}

# ---------------------------------------------------------------- CTS analysis
function Analyze([string]$label, $res) {
    $a = [pscustomobject]@{ Rows = $null; Note = '' }
    if ($res.Status -lt 0) { $a.Note = 'transport error: ' + $res.Error; Log "  [$label] $($a.Note)"; return $a }
    $root = $null
    try { $root = FromJson $res.Body } catch { $a.Note = 'non-JSON body'; Log ("  [$label] non-JSON body: " + $res.Body.Substring(0, [Math]::Min(300, $res.Body.Length))); return $a }
    if ($root -isnot [System.Collections.IDictionary]) {
        $kind = if ($root -is [array]) { 'array' } else { $root.GetType().Name }
        Log "  [$label] top-level is $kind (not object)"
        $data = $root
    } else {
        $keys = @($root.Keys)
        $desc = @()
        foreach ($k in $keys) {
            $v = $root[$k]
            if ($null -eq $v) { $t = 'null' }
            elseif ($v -is [string]) { $t = 'string(' + $v.Length + ')'; if ($v.Length -le 120) { $t += '="' + $v + '"' } }
            elseif ($v -is [array]) { $t = 'array(' + $v.Length + ')' }
            elseif ($v -is [System.Collections.IDictionary]) { $t = 'object{' + (@($v.Keys) -join ',') + '}' }
            else { $t = $v.GetType().Name + '=' + $v }
            $desc += "$k=$t"
        }
        Log "  [$label] top-level keys: $($desc -join ' | ')"
        $data = $root['data']
    }
    if ($data -is [string]) {
        $s = $data.Trim()
        if ($s.Length -eq 0) { Log "  [$label] data is EMPTY string"; $a.Rows = 0; $a.Note = 'data=""'; return $a }
        try { $data = FromJson $s; Log "  [$label] data is a STRING holding JSON (double-encoded) -> parsed" }
        catch { Log ("  [$label] data is a string but not JSON: " + $s.Substring(0, [Math]::Min(300, $s.Length))); $a.Note = 'data string not JSON'; return $a }
    }
    if ($null -eq $data) { Log "  [$label] data is null"; $a.Rows = 0; $a.Note = 'data=null'; return $a }
    if ($data -isnot [array]) { Log "  [$label] data is $($data.GetType().Name), not array"; $a.Note = 'data not array'; return $a }

    $rows = $data
    $a.Rows = $rows.Length
    Log "  [$label] rows: $($rows.Length)"
    if ($rows.Length -eq 0) { $a.Note = 'no rows'; return $a }

    # field union + sample
    $fields = @{}
    foreach ($r in $rows) { if ($r -is [System.Collections.IDictionary]) { foreach ($k in $r.Keys) { $fields[$k] = 1 } } }
    Log "  [$label] fields: $((@($fields.Keys) | Sort-Object) -join ',')"
    $sample = @(); for ($i = 0; $i -lt [Math]::Min(3, $rows.Length); $i++) { $sample += (ToJson $rows[$i]) }
    Log "  [$label] sample: $($sample -join '  ')"

    # value types of key fields (string vs number)
    $r0 = $rows[0]
    $vt = @()
    foreach ($k in @('configparam_id', 'plant_id', 'trans_dtm', 'trans_time', 'trans_value', 'trans_type')) {
        if ($r0.ContainsKey($k)) { $v = $r0[$k]; $t = if ($null -eq $v) { 'null' } else { $v.GetType().Name }; $vt += "$k=$t" }
    }
    Log "  [$label] value types (row 0): $($vt -join ', ')"

    # per trans_type, per day, times, empties, dups
    $byType = @{}; $byDay = @{}; $timesByDay = @{}; $empty = 0; $dupKeys = @{}; $dups = 0
    $cfg = @{}
    foreach ($r in $rows) {
        $tt = [string]$r['trans_type']; $dt = [string]$r['trans_dtm']; $tm = [string]$r['trans_time']
        $cid = [string]$r['configparam_id']; $val = $r['trans_value']
        $byType[$tt] = 1 + [int]$byType[$tt]
        $byDay[$dt] = 1 + [int]$byDay[$dt]
        if (-not $timesByDay.ContainsKey($dt)) { $timesByDay[$dt] = @{} }
        $timesByDay[$dt][$tm] = 1 + [int]$timesByDay[$dt][$tm]
        $isEmpty = ($null -eq $val) -or ([string]$val).Trim().Length -eq 0
        if ($isEmpty) { $empty++ }
        $k = "$dt|$cid|$tm|$($r['plant_id'])"
        if ($dupKeys.ContainsKey($k)) { $dups++ } else { $dupKeys[$k] = 1 }
        $ck = "$tt`t$cid"
        if (-not $cfg.ContainsKey($ck)) {
            $cfg[$ck] = [pscustomobject]@{ type = $tt; cfg = $cid; station = $r['station_id']; equip = $r['equipment_id']; param = $r['param_id'];
                timetype = $r['timetype_id']; measure = $r['measure_id']; eqtype = $r['equipmenttype_id']; rows = 0; nonempty = 0; first = ''; last = ''; lastval = '' }
        }
        $c = $cfg[$ck]; $c.rows++
        if (-not $isEmpty) {
            $c.nonempty++
            $stampKey = "$dt $tm"
            if ($c.first -eq '' -or $stampKey -lt $c.first) { $c.first = $stampKey }
            if ($c.last -eq '' -or $stampKey -gt $c.last) { $c.last = $stampKey; $c.lastval = [string]$val }
        }
    }
    Log "  [$label] by trans_type: $((@($byType.Keys) | Sort-Object | ForEach-Object { "$_=$($byType[$_])" }) -join ', ')"
    foreach ($d in (@($byDay.Keys) | Sort-Object)) {
        $ts = @($timesByDay[$d].Keys) | Sort-Object
        Log "  [$label] day $d : $($byDay[$d]) rows, $($ts.Count) distinct times: $($ts -join ' ')"
    }
    Log "  [$label] empty trans_value rows: $empty ; duplicate (dtm,cfg,time,plant): $dups ; distinct (type,configparam_id): $($cfg.Count)"

    $tsv = "trans_type`tconfigparam_id`tstation_id`tequipment_id`tparam_id`ttimetype_id`tmeasure_id`tequipmenttype_id`trows`tnonempty`tfirst`tlast`tlast_value`r`n"
    foreach ($c in ($cfg.Values | Sort-Object type, { [int]("0" + $_.cfg) })) {
        $tsv += "$($c.type)`t$($c.cfg)`t$($c.station)`t$($c.equip)`t$($c.param)`t$($c.timetype)`t$($c.measure)`t$($c.eqtype)`t$($c.rows)`t$($c.nonempty)`t$($c.first)`t$($c.last)`t$($c.lastval)`r`n"
    }
    [IO.File]::WriteAllText((Join-Path $out "cfg_$label.tsv"), $tsv, $utf8)
    $a.Note = "types=$($byType.Count) days=$($byDay.Count) empty=$empty dups=$dups cfg=$($cfg.Count)"
    return $a
}

function RunCts([string]$label, [int]$plant, [string]$types, [string]$begin, [string]$end, [string]$token) {
    $url = CtsUrl $plant $types $begin $end
    Log "[$label] GET plant=$plant types=$types $begin..$end"
    $res = Send 'GET' $url $null $token
    Log "  [$label] HTTP $($res.Status) in $($res.Ms) ms, $($res.Bytes) bytes $($res.Error)"
    SaveRaw $label $res $null
    $a = Analyze $label $res
    Summ $label $res $a.Rows $a.Note
    Pause-Gently
    return $a
}

# ---------------------------------------------------------------- T0 environment
if ($Day -eq '') { $dayD = (Get-Date).Date.AddDays(-1) } else { $dayD = [datetime]::ParseExact($Day, 'yyyy-MM-dd', $inv) }
$D = D $dayD; $Dm1 = D ($dayD.AddDays(-1)); $Dm6 = D ($dayD.AddDays(-6)); $Today = D ((Get-Date).Date)

Log "=== AquaDAT2 CTS probe  out=$out"
Log "params: base=$Base plant=$Plant types=$Types day=$D delayMs=$DelayMs"
Log "machine: $env:COMPUTERNAME  ps=$($PSVersionTable.PSVersion)  culture=$((Get-Culture).Name)  calendar=$((Get-Culture).Calendar.GetType().Name)  local=$((Get-Date).ToString('yyyy-MM-dd HH:mm:ss zzz', $inv))"
$hostName = ([Uri]$Base).Host
try { $ips = [Net.Dns]::GetHostAddresses($hostName) | ForEach-Object { $_.IPAddressToString }; Log "dns $hostName -> $($ips -join ', ')" }
catch { Log "dns $hostName FAILED: $($_.Exception.Message)" }
try {
    $tcp = New-Object Net.Sockets.TcpClient
    $iar = $tcp.BeginConnect($hostName, 443, $null, $null)
    $ok = $iar.AsyncWaitHandle.WaitOne(5000)
    if ($ok -and $tcp.Connected) { Log "tcp ${hostName}:443 OK" } else { Log "tcp ${hostName}:443 FAILED (timeout) - are you on the internal network?" }
    $tcp.Close()
} catch { Log "tcp ${hostName}:443 FAILED: $($_.Exception.Message)" }

# ---------------------------------------------------------------- credentials
$user = $env:AQ2_REST_USER; $pass = $env:AQ2_REST_PASS; $credSrc = 'env'
if (-not $user -or -not $pass) {
    $cands = @()
    if ($IniPath) { $cands += $IniPath }
    $cands += (Join-Path $PSScriptRoot '..\..\..\bin\Debug\net10.0\media\aquadat2.ini')
    $cands += (Join-Path $PSScriptRoot '..\..\..\bin\Release\net10.0\media\aquadat2.ini')
    $cands += (Join-Path $PSScriptRoot 'bin\media\aquadat2.ini')
    foreach ($c in $cands) {
        if (-not (Test-Path $c)) { continue }
        $sec = ''; $kv = @{}
        foreach ($ln in [IO.File]::ReadAllLines((Resolve-Path $c))) {
            $t = $ln.Trim()
            if ($t -match '^\[(.+)\]$') { $sec = $Matches[1]; continue }
            if ($sec -eq 'LOGIN' -and $t -match '^([^=;#]+)=(.*)$') { $kv[$Matches[1].Trim().ToUpperInvariant()] = $Matches[2].Trim() }
        }
        if ($kv['REST_USERNAME'] -and $kv['REST_PASSWORD']) {
            $user = $kv['REST_USERNAME']; $pass = $kv['REST_PASSWORD']; $credSrc = 'ini ' + (Resolve-Path $c); break
        }
    }
}
if (-not $user -or -not $pass) {
    $credSrc = 'prompt'
    $user = Read-Host 'AquaDAT2 username'
    $sp = Read-Host 'AquaDAT2 password' -AsSecureString
    $pass = [Runtime.InteropServices.Marshal]::PtrToStringAuto([Runtime.InteropServices.Marshal]::SecureStringToBSTR($sp))
}
Log "credentials from: $credSrc  user=$(Mask $user)"

# ---------------------------------------------------------------- T1 login (ONCE)
$loginBody = ToJson @{ username = $user; password = $pass; clientType = 'Mobile' }
$pass = $null
Log "[T1_login] POST /api/Authen/Login (clientType=Mobile)"
$lr = Send 'POST' "$Base/api/Authen/Login" $loginBody $null
$loginBody = $null
Log "  [T1_login] HTTP $($lr.Status) in $($lr.Ms) ms $($lr.Error)"
$token = $null; $refresh = $null
try {
    $lj = FromJson $lr.Body
    $topKeys = @($lj.Keys) -join ','
    $holder = $lj
    if ($lj.ContainsKey('data') -and $lj['data'] -is [System.Collections.IDictionary]) { $holder = $lj['data'] }
    $hk = @()
    foreach ($k in $holder.Keys) {
        $v = $holder[$k]
        if ($k -match '(?i)token|password|secret') { $hk += "$k=" + (Mask ([string]$v)) }
        elseif ($v -is [System.Collections.IDictionary] -or $v -is [array]) { $hk += "$k=<" + $v.GetType().Name + '>' }
        else { $hk += "$k=<" + $(if ($null -eq $v) { 'null' } else { $v.GetType().Name }) + '>' }
    }
    Log "  [T1_login] top keys: $topKeys ; status=$($lj['status']) success=$($lj['success']) message=$($lj['message']) messageCode=$($lj['messageCode'])"
    Log "  [T1_login] data keys: $($hk -join ' | ')"
    if ($holder.ContainsKey('token')) { $token = [string]$holder['token'] }
    if ($holder.ContainsKey('refreshToken')) { $refresh = [string]$holder['refreshToken'] }
} catch { Log "  [T1_login] body not JSON: $($lr.Body.Substring(0, [Math]::Min(300, $lr.Body.Length)))" }
Summ 'T1_login' $lr '' $(if ($token) { 'token ok' } else { 'NO TOKEN' })

if (-not $token) {
    if ($lr.Status -lt 0) {
        # never reached the server (wrong Wi-Fi / DNS / TLS) - no lockout risk, so no flag
        Log "LOGIN NOT SENT (no connection: $($lr.Error)). Switch to the INTERNAL network and run again."
        exit 3
    }
    New-Item -ItemType Directory -Force -Path $resultsRoot | Out-Null
    [IO.File]::WriteAllText($flag, "login failed at $stamp (HTTP $($lr.Status)). See $logFile`r`n", $utf8)
    Log "LOGIN FAILED -> wrote $flag . Stopping (no retry, protects the account)."
    exit 1
}
# JWT claims (times only; identity claims masked)
try {
    $p = $token.Split('.')[1].Replace('-', '+').Replace('_', '/')
    switch ($p.Length % 4) { 2 { $p += '==' } 3 { $p += '=' } }
    $claims = FromJson ([Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($p)))
    $epoch = [datetime]'1970-01-01T00:00:00Z'
    $times = @()
    foreach ($k in @('iat', 'nbf', 'exp')) { if ($claims.ContainsKey($k)) { $times += "$k=" + $epoch.AddSeconds([double]$claims[$k]).ToLocalTime().ToString('yyyy-MM-dd HH:mm:ss', $inv) } }
    $life = ''
    if ($claims.ContainsKey('exp') -and $claims.ContainsKey('iat')) { $life = ' lifetime=' + [Math]::Round(([double]$claims['exp'] - [double]$claims['iat']) / 3600, 2) + 'h' }
    Log "  [T1_login] jwt claims: $((@($claims.Keys)) -join ',') ; $($times -join ' ')$life ; refreshToken in login data: $([bool]$refresh)"
} catch { Log "  [T1_login] jwt decode failed: $($_.Exception.Message)" }
Pause-Gently

# ---------------------------------------------------------------- T2..T5 main reads
$null = RunCts 'T2_day' $Plant $Types $D $D $token
$null = RunCts 'T3_range2d' $Plant $Types $Dm1 $D $token
$null = RunCts 'T4_alltypes' $Plant $AllTypes $D $D $token
$null = RunCts 'T5_today' $Plant $Types $Today $Today $token
$null = RunCts 'T5b_yday_today' $Plant $AllTypes $D $Today $token
if (-not $SkipWeek) { $null = RunCts 'T10_week' $Plant $Types $Dm6 $D $token }

# ---------------------------------------------------------------- T6 error behaviour
Log "[T6] error behaviour"
$e1 = Send 'GET' (CtsUrl $Plant $Types $D $D) $null $null
Log "  [T6_noauth] HTTP $($e1.Status) body: $($e1.Body.Substring(0, [Math]::Min(300, $e1.Body.Length)))"; SaveRaw 'T6_noauth' $e1 $null; Summ 'T6_noauth' $e1 '' ''; Pause-Gently
$e2 = Send 'GET' (CtsUrl $Plant $Types $D $D) $null ($token.Substring(0, $token.Length - 3) + 'xxx')
Log "  [T6_badtoken] HTTP $($e2.Status) body: $($e2.Body.Substring(0, [Math]::Min(300, $e2.Body.Length)))"; SaveRaw 'T6_badtoken' $e2 $null; Summ 'T6_badtoken' $e2 '' ''; Pause-Gently
$null = RunCts 'T6_plant99' 99 $Types $D $D $token
$null = RunCts 'T6_begin_gt_end' $Plant $Types $D $Dm1 $token
$null = RunCts 'T6_upper_type' $Plant ($Types.ToUpperInvariant()) $D $D $token
$e3 = Send 'GET' ("$Base$CtsRoute" + "?v_plant_id=$Plant&v_trans_type=$Types&v_date_begin=" + $dayD.ToString('dd/MM/yyyy', $inv) + "&v_date_end=" + $dayD.ToString('dd/MM/yyyy', $inv)) $null $token
Log "  [T6_baddate] HTTP $($e3.Status) body: $($e3.Body.Substring(0, [Math]::Min(300, $e3.Body.Length)))"; SaveRaw 'T6_baddate' $e3 $null; Summ 'T6_baddate' $e3 '' ''; Pause-Gently

# ---------------------------------------------------------------- T9 plant sweep
if (-not $SkipPlantSweep) {
    foreach ($pid2 in @(1, 2, 3, 4, 5, 6, 7, 8, 12, 13)) { $null = RunCts "T9_plant$pid2" $pid2 $AllTypes $D $D $token }
}

# ---------------------------------------------------------------- T11 masters (plant/station ids)
foreach ($m in @('PExportWtmPlant', 'PExportWtmStation', 'PExportStationType', 'PExportTimeType')) {
    $mr = Send 'POST' "$Base/apidata/api/Master/$m" '{}' $token
    Log "[T11_$m] HTTP $($mr.Status) in $($mr.Ms) ms, $($mr.Bytes) bytes"
    SaveRaw "T11_$m" $mr '{}'; Summ "T11_$m" $mr '' ''; Pause-Gently
}

# ---------------------------------------------------------------- T8 refresh (last: may rotate the token)
if (-not $SkipRefresh) {
    if ($refresh) {
        $rr = Send 'POST' "$Base/api/Authen/verify-refresh-token" (ToJson @{ token = $refresh }) $null
        $newTok = $null
        try {
            $rj = FromJson $rr.Body; $h = $rj; if ($rj.ContainsKey('data') -and $rj['data'] -is [System.Collections.IDictionary]) { $h = $rj['data'] }
            if ($h.ContainsKey('token')) { $newTok = [string]$h['token'] }
            Log "[T8_refresh] HTTP $($rr.Status) top keys: $((@($rj.Keys)) -join ',') success=$($rj['success']) messageCode=$($rj['messageCode']) new token: $(Mask $newTok) same as old: $($newTok -eq $token)"
        } catch { Log "[T8_refresh] HTTP $($rr.Status) non-JSON: $($rr.Body.Substring(0, [Math]::Min(300, $rr.Body.Length)))" }
        Summ 'T8_refresh' $rr '' $(if ($newTok) { 'new token' } else { 'no token' })
        Pause-Gently
        if ($newTok) { $null = RunCts 'T8b_after_refresh' $Plant $Types $D $D $newTok }
    } else { Log "[T8_refresh] skipped: login returned no refreshToken" }
}

$http.Dispose()
Log "=== done. Results: $out"
Log "Switch back to the hotspot and tell Claude the folder name: cts_$stamp"
