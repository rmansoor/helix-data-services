# Packs powerbi/Helix into Helix.mez (a zip of the connector's files) for Power BI Desktop's Custom Connectors folder.
#   .\powerbi\build-mez.ps1 [-Out <folder>]
param([string]$Out = (Join-Path $PSScriptRoot "target"))
$ErrorActionPreference = "Stop"
$src = Join-Path $PSScriptRoot "Helix"
New-Item -ItemType Directory -Force -Path $Out | Out-Null
$zip = Join-Path $Out "Helix.zip"
$mez = Join-Path $Out "Helix.mez"
Remove-Item $zip, $mez -ErrorAction SilentlyContinue
Compress-Archive -Path (Join-Path $src "*") -DestinationPath $zip
Move-Item $zip $mez
Write-Host "built $mez"
