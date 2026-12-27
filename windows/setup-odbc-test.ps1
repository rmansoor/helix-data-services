<#
.SYNOPSIS
  CWDI-505: sets up a Helix Data Services sandbox and the Apache Arrow Flight SQL ODBC driver on this Windows
  machine, then runs the ODBC test matrix.

.DESCRIPTION
  Everything runs on this machine; nothing connects to any other Helix machine.
    1. Downloads, and checks against the SHA-256/SHA-512 values written below:
         - Eclipse Temurin JDK 21 (zip, no installer),
         - Apache Maven (zip),
         - the Apache Arrow Flight SQL ODBC driver 27.0.0 (64-bit MSI from the Apache Arrow GitHub release),
       and the helix-data-services source at -Ref from GitHub (public repository).
    2. Builds the sandbox server (a stand-alone Helix Data Services endpoint with sample services) with Maven.
    3. Makes a self-signed TLS certificate for localhost and random sign-ins on this machine
       (C:\HelixSandbox\conf, readable only by you, SYSTEM and Administrators). Nothing secret is in the repository.
    4. Starts the sandbox on localhost:32010 (TLS), installs the ODBC driver, creates the 64-bit system DSN
       "Helix Sandbox", and runs the ODBC checks. The report goes to C:\HelixSandbox\logs\odbc-check.txt
       with passwords and tokens masked.

  Run it in Windows PowerShell as Administrator (the MSI and the system DSN need it):
    Set-ExecutionPolicy -Scope Process Bypass -Force
    .\setup-odbc-test.ps1                      # everything
    .\setup-odbc-test.ps1 -SkipBuild           # again later: keep the build, restart and check
  To stop the sandbox:  C:\HelixSandbox\stop-sandbox.ps1     To start it again:  C:\HelixSandbox\start-sandbox.ps1

.PARAMETER Ref
  The helix-data-services commit or branch to build. The reviewer gives you the commit.
#>
[CmdletBinding()]
param(
  [string]$Ref = "main",
  [string]$Root = "C:\HelixSandbox",
  [int]$Port = 32010,
  [long]$Orders = 1000000,
  [switch]$SkipBuild,
  [switch]$SkipOdbc,
  [switch]$SkipChecks
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"   # Invoke-WebRequest is many times slower with the progress bar
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

# ---------------------------------------------------------------- pinned downloads (checked before use)
$Jdk = @{
  Url    = "https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.zip"
  File   = "OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.zip"
  Hash   = "bbebea1469996b276683c9299c227b294f85c847039c82633218186a4ad4fbf2"; Algorithm = "SHA256"
}
$Maven = @{
  Url    = "https://archive.apache.org/dist/maven/maven-3/3.9.16/binaries/apache-maven-3.9.16-bin.zip"
  File   = "apache-maven-3.9.16-bin.zip"
  Hash   = "ed41650d42485cfc243fad22158caf9cbb5dc408ce7a09ddb94dd42a019de929ca43065bfa450612cf12bf78b5cafa3884b96c090de326ff590448c933454af3"
  Algorithm = "SHA512"
}
$Odbc = @{
  Url    = "https://github.com/apache/arrow/releases/download/apache-arrow-27.0.0/Apache-Arrow-Flight-SQL-ODBC-27.0.0-win64.msi"
  File   = "Apache-Arrow-Flight-SQL-ODBC-27.0.0-win64.msi"
  Hash   = "aa2b423cd5b0af5c08f82d53424059d6b89876556af902a8bafd8f505b06e078"; Algorithm = "SHA256"
}
$OdbcDriver = "Apache Arrow Flight SQL ODBC Driver"
$Dsn = "Helix Sandbox"

function Step($text) { Write-Host ""; Write-Host "== $text" -ForegroundColor Cyan }

function Get-Checked($d) {
  $path = Join-Path "$Root\downloads" $d.File
  if (Test-Path $path) {
    if ((Get-FileHash $path -Algorithm $d.Algorithm).Hash -eq $d.Hash.ToUpper()) {
      Write-Host "   have $($d.File) (checksum ok)"; return $path
    }
    Remove-Item $path
  }
  Write-Host "   downloading $($d.Url)"
  Invoke-WebRequest -Uri $d.Url -OutFile $path -UseBasicParsing
  $got = (Get-FileHash $path -Algorithm $d.Algorithm).Hash
  if ($got -ne $d.Hash.ToUpper()) {
    Remove-Item $path
    throw "$($d.File): $($d.Algorithm) is $got, expected $($d.Hash). The file was deleted; nothing was installed."
  }
  Write-Host "   $($d.Algorithm) ok: $($d.File)"
  return $path
}

function Test-Port([int]$p) {
  $c = New-Object Net.Sockets.TcpClient
  try { $c.Connect("127.0.0.1", $p); return $true } catch { return $false } finally { $c.Close() }
}

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
  [Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin -and -not $SkipOdbc) { throw "Run this in Windows PowerShell as Administrator (the MSI and the system DSN need it)." }

foreach ($d in "downloads", "tools", "src", "conf", "work", "logs", "m2") {
  New-Item -ItemType Directory -Force -Path (Join-Path $Root $d) | Out-Null
}

# ---------------------------------------------------------------- 1. Java 21 and Maven
Step "Java 21 (Eclipse Temurin) and Maven"
function Find-Jdk { Get-ChildItem "$Root\tools" -Directory -Filter "jdk-21*" | Where-Object { Test-Path "$($_.FullName)\bin\java.exe" } | Select-Object -First 1 }
if (-not (Find-Jdk)) {
  Expand-Archive (Get-Checked $Jdk) -DestinationPath "$Root\tools" -Force
}
$javaHome = (Find-Jdk).FullName
$mvnHome = Join-Path $Root "tools\apache-maven-3.9.16"
if (-not (Test-Path "$mvnHome\bin\mvn.cmd")) {
  Expand-Archive (Get-Checked $Maven) -DestinationPath "$Root\tools" -Force
}
$env:JAVA_HOME = $javaHome
$env:Path = "$javaHome\bin;$mvnHome\bin;$env:Path"
# through cmd: Windows PowerShell 5.1 turns a native program's stderr into errors under "Stop"
cmd /c "`"$javaHome\bin\java.exe`" -version 2>&1" | Select-Object -First 1 | ForEach-Object { Write-Host "   $_" }

# ---------------------------------------------------------------- 2. the sandbox server
$server = Join-Path $Root "server"
if (-not $SkipBuild) {
  Step "helix-data-services at $Ref (source from GitHub), built with Maven"
  $zip = Join-Path "$Root\downloads" "helix-data-services-src.zip"
  Invoke-WebRequest -Uri "https://github.com/rmansoor/helix-data-services/archive/$Ref.zip" -OutFile $zip -UseBasicParsing
  Remove-Item -Recurse -Force "$Root\src\*" -ErrorAction SilentlyContinue
  Expand-Archive $zip -DestinationPath "$Root\src" -Force
  $srcDir = (Get-ChildItem "$Root\src" -Directory | Select-Object -First 1).FullName
  Write-Host "   source in $srcDir"
  Push-Location $srcDir
  try {
    & mvn.cmd -B -ntp "-Dmaven.repo.local=$Root\m2" -DskipTests -pl sandbox -am package
    if ($LASTEXITCODE -ne 0) { throw "the Maven build failed (exit $LASTEXITCODE)" }
  } finally { Pop-Location }
  if (Test-Path "$Root\stop-sandbox.ps1") { & "$Root\stop-sandbox.ps1" }
  Remove-Item -Recurse -Force $server -ErrorAction SilentlyContinue
  New-Item -ItemType Directory -Force -Path $server | Out-Null
  $jar = Get-ChildItem "$srcDir\sandbox\target" -Filter "helix-data-services-sandbox-*.jar" |
    Where-Object { $_.Name -notmatch "sources|tests" } | Select-Object -First 1
  Copy-Item $jar.FullName "$server\helix-data-services-sandbox.jar"   # its manifest finds lib\ next to it
  Copy-Item -Recurse "$srcDir\sandbox\target\lib" "$server\lib"
  Copy-Item "$srcDir\windows\OdbcCheck.cs" "$Root\OdbcCheck.cs" -Force
}
$jarName = "helix-data-services-sandbox.jar"

Step "TLS certificate and sign-ins (made on this machine)"
& "$javaHome\bin\java.exe" -jar "$server\$jarName" init "$Root\conf"
if ($LASTEXITCODE -ne 0) { throw "init failed" }
# Only you, SYSTEM and Administrators may read the key and the sign-ins.
& icacls "$Root\conf" /inheritance:r /grant:r "$($env:USERNAME):(OI)(CI)F" "SYSTEM:(OI)(CI)F" "Administrators:(OI)(CI)F" | Out-Null

# start/stop helpers
@"
`$ErrorActionPreference = "Stop"
`$pidFile = "$Root\sandbox.pid"
if (Test-Path `$pidFile) { Write-Host "already running (pid `$(Get-Content `$pidFile)); run stop-sandbox.ps1 first"; exit 0 }
`$p = Start-Process -FilePath "$javaHome\bin\java.exe" -WorkingDirectory "$Root" -WindowStyle Hidden -PassThru ``
  -RedirectStandardOutput "$Root\logs\sandbox.out.log" -RedirectStandardError "$Root\logs\sandbox.err.log" ``
  -ArgumentList @("-Xmx2g", "--add-opens=java.base/java.nio=ALL-UNNAMED", "-jar", "$server\$jarName",
    "--cert", "$Root\conf\server.crt", "--key", "$Root\conf\server.key", "--credentials", "$Root\conf\sandbox.properties",
    "--host", "127.0.0.1", "--port", "$Port", "--orders", "$Orders", "--work", "$Root\work", "--log-sql", "true")
Set-Content `$pidFile `$p.Id
Write-Host "sandbox started (pid `$(`$p.Id)); log: $Root\logs\sandbox.out.log"
"@ | Set-Content "$Root\start-sandbox.ps1"
@"
`$pidFile = "$Root\sandbox.pid"
if (Test-Path `$pidFile) {
  Stop-Process -Id (Get-Content `$pidFile) -Force -ErrorAction SilentlyContinue
  Remove-Item `$pidFile
  Write-Host "sandbox stopped"
} else { Write-Host "sandbox not running" }
"@ | Set-Content "$Root\stop-sandbox.ps1"

Step "Start the sandbox on localhost:$Port"
& "$Root\stop-sandbox.ps1" | Out-Null
& "$Root\start-sandbox.ps1"
$deadline = (Get-Date).AddMinutes(3)
while (-not (Test-Port $Port)) {
  if ((Get-Date) -gt $deadline) {
    Get-Content "$Root\logs\sandbox.err.log" -Tail 30
    throw "the sandbox did not open port $Port within 3 minutes; see $Root\logs"
  }
  Start-Sleep -Seconds 2
}
Get-Content "$Root\logs\sandbox.out.log" | ForEach-Object { Write-Host "   $_" }

# ---------------------------------------------------------------- 3. the ODBC driver and DSN
if (-not $SkipOdbc) {
  Step "Apache Arrow Flight SQL ODBC driver 27.0.0"
  if (-not (Get-OdbcDriver -Name $OdbcDriver -Platform "64-bit" -ErrorAction SilentlyContinue)) {
    $msi = Get-Checked $Odbc
    $sig = Get-AuthenticodeSignature $msi
    Write-Host "   MSI signature: $($sig.Status) $($sig.SignerCertificate.Subject)"
    $p = Start-Process msiexec.exe -Wait -PassThru -ArgumentList @("/i", "`"$msi`"", "/qn", "/norestart",
      "/l*v", "`"$Root\logs\odbc-msi.log`"")
    if ($p.ExitCode -ne 0) { throw "the driver MSI failed with exit code $($p.ExitCode); see $Root\logs\odbc-msi.log" }
  }
  $drv = Get-OdbcDriver -Name $OdbcDriver -Platform "64-bit"
  Write-Host "   installed: $($drv.Name) ($($drv.Attribute['Driver']))"

  Step "System DSN '$Dsn' (64-bit)"
  # Written to the registry as the ODBC administrator does: Add-OdbcDsn goes through the driver's ConfigDSN,
  # which (27.0.0) does not register a DSN without its window.
  $ini = "HKLM:\SOFTWARE\ODBC\ODBC.INI"
  Remove-Item "$ini\$Dsn" -Recurse -ErrorAction SilentlyContinue
  New-Item -Path "$ini\$Dsn" -Force | Out-Null
  $props = [ordered]@{
    Driver = $drv.Attribute["Driver"]; host = "localhost"; port = "$Port"; useEncryption = "true";
    useSystemTrustStore = "false"; trustedCerts = "$Root\conf\server.crt"; disableCertificateVerification = "false"
  }
  foreach ($k in $props.Keys) { New-ItemProperty -Path "$ini\$Dsn" -Name $k -Value $props[$k] -PropertyType String -Force | Out-Null }
  if (-not (Test-Path "$ini\ODBC Data Sources")) { New-Item -Path "$ini\ODBC Data Sources" -Force | Out-Null }
  New-ItemProperty -Path "$ini\ODBC Data Sources" -Name $Dsn -Value $OdbcDriver -PropertyType String -Force | Out-Null
  $check = Get-OdbcDsn -Name $Dsn -DsnType System -Platform "64-bit" -ErrorAction SilentlyContinue
  if (-not $check) { throw "the DSN '$Dsn' was not registered" }
  Write-Host "   host=localhost port=$Port TLS on, trusting $Root\conf\server.crt; no user or password stored"
}

# ---------------------------------------------------------------- 4. the checks
if (-not $SkipChecks) {
  Step "ODBC checks"
  $creds = @{}
  Get-Content "$Root\conf\sandbox.properties" | Where-Object { $_ -match "^[a-z]+\.[a-z]+=" } | ForEach-Object {
    $k, $v = $_ -split "=", 2; $creds[$k] = $v
  }
  Add-Type -Path "$Root\OdbcCheck.cs" -ReferencedAssemblies "System.Data", "System.Xml"
  $report = [HelixOdbcCheck]::Run($Dsn, $Port, "$Root\conf\server.crt", $creds["user.analyst"],
    $creds["user.viewer"], $creds["token.analyst"], $Orders)
  $report | Set-Content -Encoding UTF8 "$Root\logs\odbc-check.txt"
  $report -split "`r?`n" | ForEach-Object {
    if ($_ -like "FAIL*") { Write-Host $_ -ForegroundColor Red } elseif ($_ -like "PASS*") { Write-Host $_ -ForegroundColor Green } else { Write-Host $_ }
  }
}

Step "Sandbox ready"
if (-not $SkipChecks) {
  Write-Host "Report: $Root\logs\odbc-check.txt (passwords and tokens masked). Send it back as it is."
  Write-Host "Sign-ins for the Excel checklist are in $Root\conf\sandbox.properties (user.analyst, user.viewer)."
}
Write-Host "The sandbox keeps running; stop it with $Root\stop-sandbox.ps1."
