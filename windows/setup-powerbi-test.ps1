<#
.SYNOPSIS
  CWDI-504: sets up the Helix Data Services sandbox and the Helix Power BI connector on this Windows machine, then
  checks the connector with Microsoft's Power Query test tool (PQTest).

.DESCRIPTION
  Everything runs on this machine; nothing connects to any other Helix machine.
    1. Runs setup-odbc-test.ps1 -SkipOdbc -SkipChecks: pinned and checked Java 21 and Maven, the sandbox built from
       the helix-data-services source at -Ref, a self-signed certificate and random sign-ins made here, and the
       sandbox started on localhost:32010 (TLS).
    2. Trusts the sandbox's certificate for this machine (Cert:\LocalMachine\Root). Power BI's ADBC Flight SQL
       driver uses the Windows certificate store. Remove it later with -RemoveCertificate.
    3. Builds the connector (Helix.mez) from the same source and copies it to
       Documents\Power BI Desktop\Custom Connectors.
    4. Downloads Microsoft.PowerQuery.SdkTools 2.160.2 from nuget.org (pinned SHA-512), which has PQTest.exe and the
       same ADBC Flight SQL driver as Power BI Desktop, and runs the connector checks. The report goes to
       C:\HelixSandbox\logs\powerbi-check.txt.
  Power BI Desktop itself is installed by you (Microsoft Store or the download page); see the checklist.

  Run it in Windows PowerShell as Administrator (the certificate store needs it):
    Set-ExecutionPolicy -Scope Process Bypass -Force
    .\setup-powerbi-test.ps1 -Ref <commit>
    .\setup-powerbi-test.ps1 -SkipBuild          # again later: keep the build, restart and check
    .\setup-powerbi-test.ps1 -RemoveCertificate  # stop trusting the sandbox certificate, and stop the sandbox

.PARAMETER Ref
  The helix-data-services commit to build. The reviewer gives you the commit.
#>
[CmdletBinding()]
param(
  [string]$Ref = "main",
  [string]$Root = "C:\HelixSandbox",
  [int]$Port = 32010,
  [long]$Orders = 1000000,
  [switch]$SkipBuild,
  [switch]$SkipChecks,
  [switch]$RemoveCertificate,
  [switch]$Probes
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$SdkTools = @{
  Url  = "https://api.nuget.org/v3-flatcontainer/microsoft.powerquery.sdktools/2.160.2/microsoft.powerquery.sdktools.2.160.2.nupkg"
  File = "microsoft.powerquery.sdktools.2.160.2.nupkg"
  Hash = "b90448c71b123c945ebdabd7a710b077f62f23cf33a77e895b1df75d5ccbc6525a819d5f0de58dc3430835325738683ad30b7eae9259e14b59a486bc7195b21b"
  Algorithm = "SHA512"
}
$CertSubject = "CN=localhost"

function Step($text) { Write-Host ""; Write-Host "== $text" -ForegroundColor Cyan }

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
  [Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin) { throw "Run this in Windows PowerShell as Administrator (the machine certificate store needs it)." }

function Get-SandboxCertificates {
  $crt = "$Root\conf\server.crt"
  if (-not (Test-Path $crt)) { return @() }
  $mine = New-Object Security.Cryptography.X509Certificates.X509Certificate2 $crt
  return @(Get-ChildItem Cert:\LocalMachine\Root | Where-Object { $_.Thumbprint -eq $mine.Thumbprint })
}

if ($RemoveCertificate) {
  Step "Stop trusting the sandbox certificate"
  $found = Get-SandboxCertificates
  $found | ForEach-Object { Remove-Item "Cert:\LocalMachine\Root\$($_.Thumbprint)"; Write-Host "   removed $($_.Thumbprint)" }
  if (-not $found) { Write-Host "   not trusted; nothing to remove" }
  if (Test-Path "$Root\stop-sandbox.ps1") { & "$Root\stop-sandbox.ps1" }
  return
}

# ---------------------------------------------------------------- 1. Java, the sandbox, certificate and sign-ins
$odbcScript = Join-Path $PSScriptRoot "setup-odbc-test.ps1"
if (-not (Test-Path $odbcScript)) {
  $odbcScript = Join-Path $env:TEMP "setup-odbc-test.ps1"
  Invoke-WebRequest -UseBasicParsing -OutFile $odbcScript `
    -Uri "https://raw.githubusercontent.com/rmansoor/helix-data-services/$Ref/windows/setup-odbc-test.ps1"
}
$common = @{ Ref = $Ref; Root = $Root; Port = $Port; Orders = $Orders; SkipOdbc = $true; SkipChecks = $true }
if ($SkipBuild) { $common.SkipBuild = $true }
& $odbcScript @common
$srcDir = (Get-ChildItem "$Root\src" -Directory | Select-Object -First 1).FullName

# ---------------------------------------------------------------- 2. trust the sandbox certificate
Step "Trust the sandbox certificate on this machine (Cert:\LocalMachine\Root)"
if (-not (Get-SandboxCertificates)) {
  $c = Import-Certificate -FilePath "$Root\conf\server.crt" -CertStoreLocation Cert:\LocalMachine\Root
  Write-Host "   trusted $($c.Subject), thumbprint $($c.Thumbprint), until $($c.NotAfter)"
} else { Write-Host "   already trusted" }

# ---------------------------------------------------------------- 3. the connector
Step "Helix Power BI connector (Helix.mez)"
& "$srcDir\powerbi\build-mez.ps1" -Out "$Root\powerbi"
$mez = "$Root\powerbi\Helix.mez"
$custom = Join-Path ([Environment]::GetFolderPath("MyDocuments")) "Power BI Desktop\Custom Connectors"
New-Item -ItemType Directory -Force -Path $custom | Out-Null
Copy-Item $mez (Join-Path $custom "Helix.mez") -Force
Write-Host "   copied to $custom"

if ($SkipChecks) { Step "Done"; return }

# ---------------------------------------------------------------- 4. PQTest checks
Step "Power Query SDK tools (PQTest) 2.160.2"
$pkg = Join-Path "$Root\downloads" $SdkTools.File
if (-not (Test-Path $pkg) -or (Get-FileHash $pkg -Algorithm SHA512).Hash -ne $SdkTools.Hash.ToUpper()) {
  Write-Host "   downloading $($SdkTools.Url)"
  Invoke-WebRequest -Uri $SdkTools.Url -OutFile $pkg -UseBasicParsing
  $got = (Get-FileHash $pkg -Algorithm SHA512).Hash
  if ($got -ne $SdkTools.Hash.ToUpper()) { Remove-Item $pkg; throw "SdkTools: SHA512 is $got, expected $($SdkTools.Hash)" }
}
Write-Host "   SHA512 ok"
$sdk = "$Root\tools\pqsdk"
if (-not (Test-Path "$sdk\tools\PQTest.exe")) {
  $zip = "$Root\downloads\sdktools.zip"
  Copy-Item $pkg $zip -Force
  Expand-Archive $zip -DestinationPath $sdk -Force
  Remove-Item $zip
}
$pqtest = "$sdk\tools\PQTest.exe"

$creds = @{}
Get-Content "$Root\conf\sandbox.properties" | Where-Object { $_ -match "^[a-z]+\.[a-z]+=" } | ForEach-Object {
  $k, $v = $_ -split "=", 2; $creds[$k] = $v
}
$secrets = @($creds.Values)
function Mask([string]$text) { foreach ($s in $secrets) { if ($s) { $text = $text.Replace($s, "***") } }; return $text }

$queries = "$Root\powerbi\checks"
New-Item -ItemType Directory -Force -Path $queries | Out-Null
$server = "localhost:$Port"
function Query($name, $body) {
  $file = Join-Path $queries "$name.query.pq"
  # every check starts from the same source, so one credential covers them all
  ("let`r`n    Source = Helix.Contents(""$server""),`r`n    Main = Source{[Name = ""main""]}[Data],`r`n" +
   "    Orders = Main{[Name = ""orders""]}[Data],`r`n    Result = $body`r`nin`r`n    Result") |
    Set-Content -Encoding UTF8 $file
  return $file
}

function Set-Credential($kind, $values) {
  $template = & $pqtest credential-template -e $mez -q $script:anyQuery -p -ak $kind | Out-String
  foreach ($k in $values.Keys) { $template = $template.Replace("`$`$$k`$`$", ($values[$k] -replace '\\', '\\' -replace '"', '\"')) }
  if ($kind -eq "Key") { $template = [regex]::Replace($template, '\$\$[A-Z_]+\$\$', $values["KEY"]) }
  $out = $template | & $pqtest set-credential -e $mez -q $script:anyQuery -p | Out-String
  if ($out -notmatch '"Status":\s*"Success"') { throw "set-credential ($kind) failed: $(Mask $out)" }
}

$lines = New-Object Collections.Generic.List[string]
$passed = 0; $failed = 0
function Check($name, $file, [switch]$Fold, [string]$ExpectError) {
  $cmd = @("run-test", "-e", $mez, "-q", $file, "-p")
  if ($Fold) { $cmd += "-foff" }
  $w = [Diagnostics.Stopwatch]::StartNew()
  $raw = & $pqtest @cmd | Out-String
  $ms = $w.ElapsedMilliseconds
  $text = Mask $raw
  $status = $null
  try { $status = @($raw | ConvertFrom-Json)[0].Status } catch { }
  $output = ""
  try { $output = (@($raw | ConvertFrom-Json)[0].Output | ConvertTo-Json -Depth 6 -Compress) } catch { }
  $ok = if ($ExpectError) { $status -ne "Passed" -and $raw -match $ExpectError } else { $status -eq "Passed" }
  if ($ok) {
    $script:passed++
    $detail = if ($ExpectError) { "refused: " + ([regex]::Match($text, "[^""]*$ExpectError[^""]*").Value) } else { Mask $output }
    if ($detail.Length -gt 400) { $detail = $detail.Substring(0, 400) + "..." }
    $lines.Add("PASS  $name ($ms ms): $detail")
  } else {
    $script:failed++
    $short = ($text -replace "\s+", " ")
    if ($short.Length -gt 1500) { $short = $short.Substring(0, 1500) + "..." }
    $lines.Add("FAIL  $name ($ms ms): status $status; $short")
  }
}

Step "Connector checks"
$q = @{}
$q.nav = Query "navigation" 'let names = List.Sort(Main[Name]), projects = Source[Name] in
      if List.Contains(projects, "main") and names = {"customers", "orders", "orders_slow", "type_samples"}
      then "projects: " & Text.Combine(projects, ",") & "; services in main: " & Text.Combine(names, ",")
      else error ("projects " & Text.Combine(projects, ",") & "; services " & Text.Combine(names, ","))'
$script:anyQuery = $q.nav
$q.filter = Query "filter" 'let n = Table.RowCount(Table.SelectRows(Orders, each [region] = "North" and [order_date] >= #date(2024, 1, 1))) in
      if n = 98951 then "North since 2024: " & Text.From(n) & " rows" else error ("expected 98951, got " & Text.From(n))'
$q.group = Query "group" 'let g = Table.Buffer(Table.Group(Orders, {"region"}, {{"n", each Table.RowCount(_), Int64.Type}})),
      total = List.Sum(g[n]), nulls = Table.SelectRows(g, each [region] = null){0}[n] in
      if Table.RowCount(g) = 6 and total = 1000000 and nulls = 10309 then "6 regions, 1,000,000 rows, 10,309 without a region"
      else error ("groups " & Text.From(Table.RowCount(g)) & ", total " & Text.From(total) & ", null " & Text.From(nulls))'
$q.top = Query "top" 'let t = Table.Buffer(Table.FirstN(Table.Sort(Table.SelectColumns(Orders, {"order_id", "amount"}), {{"amount", Order.Descending}, {"order_id", Order.Ascending}}), 5)),
      amounts = List.Transform(t[amount], Text.From), largest = Table.Buffer(Table.Group(Orders, {}, {{"m", each List.Max([amount]), type number}})){0}[m] in
      if Table.RowCount(t) = 5 and t{0}[amount] = largest and t[amount] = List.Sort(t[amount], Order.Descending)
      then "top 5 by amount: " & Text.Combine(amounts, ", ")
      else error ("wrong top 5: " & Text.Combine(amounts, ", ") & "; largest " & Text.From(largest))'
$q.types = Query "types" 'let t = Main{[Name = "type_samples"]}[Data], r2 = t{[id = 2]}, r3 = t{[id = 3]}, r4 = t{[id = 4]},
      checks = {
        {"label", r2[label] = "Z#(00FC)rich #(2013) #(6771)#(4EAC) #(2013) #(0395)#(03BB)#(03BB)#(03AC)#(03B4)#(03B1)"},
        {"whole", r3[whole] = Int64.From("9223372036854775807")},
        {"money", r3[money] = Decimal.From("99999999999999.9999")},
        {"day", r3[day] = #date(9999, 12, 31)},
        {"flag", r3[flag] = true},
        {"small", r2[small] = -32768},
        {"nulls", r4[label] = null and r4[money] = null and r4[day] = null and r4[flag] = null},
        {"money type", Type.Is(Value.Type(r3[money]), Number.Type)},
        {"day type", Value.Is(r3[day], Date.Type)},
        {"moment type", Value.Is(r3[moment], DateTime.Type)}
      },
      bad = List.Select(checks, each not _{1}) in
      if List.IsEmpty(bad) then "types ok: " & Text.Combine(List.Transform(checks, each _{0}), ", ")
      else error ("wrong: " & Text.Combine(List.Transform(bad, each _{0}), ", "))'
$q.native = Query "native" 'let t = Value.NativeQuery(Main, "SELECT COUNT(*) AS n FROM orders WHERE region IS NULL"), n = t{0}[n] in
      if n = 10309 then "native SQL: 10309 rows without a region" else error ("got " & Text.From(n))'
$q.customers = Query "customers" 'let n = Table.RowCount(Main{[Name = "customers"]}[Data]) in
      if n = 10000 then "customers: 10000 rows" else error ("got " & Text.From(n))'
$q.viewer = Query "viewer" 'let names = Main[Name] in
      if names = {"customers"} then "viewer sees: customers" else error ("viewer sees " & Text.Combine(names, ","))'

Set-Credential "UsernamePassword" @{ USERNAME = "analyst"; PASSWORD = $creds["user.analyst"] }
Check "navigation: projects and services (information_schema)" $q.nav
Check "filter folds (DirectQuery rules): North since 2024" $q.filter -Fold
Check "group by region folds" $q.group -Fold
Check "sort and top 5 fold" $q.top -Fold
Check "types: BIGINT, SMALLINT, DECIMAL, DATE, TIMESTAMP, BOOLEAN, text, NULL" $q.types
Check "native SQL (Value.NativeQuery)" $q.native

Set-Credential "Key" @{ KEY = $creds["token.analyst"] }
Check "sign in with an API token" $q.customers

Set-Credential "UsernamePassword" @{ USERNAME = "viewer"; PASSWORD = $creds["user.viewer"] }
Check "permissions: viewer sees only customers" $q.viewer

Set-Credential "UsernamePassword" @{ USERNAME = "analyst"; PASSWORD = "not-the-password" }
Check "wrong password refused (Power BI asks for credentials again)" $q.customers -ExpectError "credentials provided for the Helix source are invalid"

# Folding probes: INFO lines only. Each runs with folding required; the sandbox log shows the SQL that arrived.
if ($Probes) {
  Set-Credential "UsernamePassword" @{ USERNAME = "analyst"; PASSWORD = $creds["user.analyst"] }
  $probeList = [ordered]@{
    "count" = 'Table.RowCount(Orders)'
    "filter text" = 'Table.RowCount(Table.SelectRows(Orders, each [region] = "North"))'
    "filter date" = 'Table.RowCount(Table.SelectRows(Orders, each [order_date] >= #date(2024, 1, 1)))'
    "filter number" = 'Table.RowCount(Table.SelectRows(Orders, each [quantity] > 15))'
    "filter rows" = 'Table.Buffer(Table.FirstN(Table.SelectRows(Orders, each [region] = "North"), 3))'
    "distinct" = 'Table.Buffer(Table.Distinct(Table.SelectColumns(Orders, {"region"})))'
    "group keys" = 'Table.Buffer(Table.Group(Orders, {"region"}, {}))'
    "group count" = 'Table.Buffer(Table.Group(Orders, {"region"}, {{"n", each Table.RowCount(_), Int64.Type}}))'
    "group sum" = 'Table.Buffer(Table.Group(Orders, {"region"}, {{"s", each List.Sum([quantity]), type number}}))'
    "max" = 'Table.Buffer(Table.Group(Orders, {}, {{"m", each List.Max([amount]), type number}}))'
  }
  foreach ($name in $probeList.Keys) {
    $file = Query ("probe-" + ($name -replace " ", "-")) $probeList[$name]
    Write-Host "PROBE $name at $(Get-Date -Format HH:mm:ss)"
    $raw = & $pqtest run-test -e $mez -q $file -p -foff | Out-String
    $st = $null; try { $st = @($raw | ConvertFrom-Json)[0].Status } catch { }
    $why = ""; if ($st -ne "Passed") { try { $why = @($raw | ConvertFrom-Json)[0].Details } catch { } }
    $lines.Add("INFO  probe '$name' with folding required: $st $why")
  }
  # engine traces for one aggregate, to see why it does not fold
  $file = Join-Path $queries "probe-group-count.query.pq"
  $since = Get-Date
  $ErrorActionPreference = "Continue"
  $trace = Mask (& $pqtest run-test -e $mez -q $file -p -foff -l all 2>&1 | Out-String)
  $ErrorActionPreference = "Stop"
  Write-Host "---- files written by the traced run"
  foreach ($d in @("$env:LOCALAPPDATA\Microsoft\pqtest", "$env:TEMP", "$sdk\tools", (Get-Location).Path)) {
    if (Test-Path $d) {
      Get-ChildItem $d -Recurse -File -ErrorAction SilentlyContinue | Where-Object { $_.LastWriteTime -ge $since } |
        Select-Object -First 20 | ForEach-Object {
          Write-Host "   $($_.FullName) ($($_.Length) bytes)"
          if ($_.Length -lt 50MB -and $_.Extension -in ".log", ".txt", ".json", ".etl.txt") {
            $trace += "`n" + (Mask (Get-Content $_.FullName -Raw -ErrorAction SilentlyContinue))
          }
        }
    }
  }
  $trace | Set-Content -Encoding UTF8 "$Root\logs\pqtest-trace.txt"
  Write-Host "---- PQTest trace (group count), lines about folding or SQL"
  $trace -split "`r?`n" | Where-Object { $_ -match "(?i)fold|sql|aggregat|exception|error|unsupported|not supported" } |
    Select-Object -First 120 | ForEach-Object { Write-Host ($_.Substring(0, [Math]::Min(600, $_.Length))) }
}

# leave no sign-in behind in PQTest's store
& $pqtest delete-credential -e $mez -q $q.nav -p | Out-Null

$report = @("Helix Data Services Power BI connector check (CWDI-504): $passed passed, $failed failed, " +
  (Get-Date -Format "yyyy-MM-dd HH:mm") + ", " + [Environment]::OSVersion.VersionString + ", PQTest 2.160.2") + $lines
$report | Set-Content -Encoding UTF8 "$Root\logs\powerbi-check.txt"
$report | ForEach-Object {
  if ($_ -like "FAIL*") { Write-Host $_ -ForegroundColor Red } elseif ($_ -like "PASS*") { Write-Host $_ -ForegroundColor Green } else { Write-Host $_ }
}

Step "Done"
Write-Host "Report: $Root\logs\powerbi-check.txt (passwords and tokens masked). Send it back as it is."
Write-Host "Helix.mez is in $custom. Install Power BI Desktop and follow the checklist."
Write-Host "Sign-ins for the checklist are in $Root\conf\sandbox.properties (user.analyst, user.viewer, token.analyst)."
