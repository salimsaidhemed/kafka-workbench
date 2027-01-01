# Test the deliverables, not the pre-archive dist tree. No broker connection.
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$version = (python -c "from version import APP_VERSION; print(APP_VERSION)").Trim()
if ($LASTEXITCODE -ne 0) { throw "Version lookup failed" }
$prefix = "Kafka-Workbench-$version-windows-x64"
$temp = Join-Path ([System.IO.Path]::GetTempPath()) ("Kafka Workbench portable test " + [guid]::NewGuid())
New-Item -ItemType Directory -Path $temp | Out-Null
function Test-Executable([string]$path) {
    $p = Start-Process -FilePath $path -WorkingDirectory (Split-Path $path) -ArgumentList '--smoke-test' -PassThru
    if (-not $p.WaitForExit(90000)) { $p.Kill(); throw "Portable smoke test timed out: $path" }
    if ($p.ExitCode -ne 0) { throw "Portable smoke test failed ($($p.ExitCode)): $path" }
}
try {
    # The standalone EXE must work in its own empty directory.
    $single = Join-Path $temp 'single file'
    New-Item -ItemType Directory -Path $single | Out-Null
    $exe = Join-Path $single "$prefix-portable.exe"
    Copy-Item "artifacts/$prefix-portable.exe" $exe
    Test-Executable $exe
    $unpacked = Join-Path $temp 'extracted folder'
    Expand-Archive -LiteralPath "artifacts/$prefix-portable.zip" -DestinationPath $unpacked
    Test-Executable (Join-Path $unpacked 'KafkaWorkbench/KafkaWorkbench.exe')
    Write-Host "Both distributed portable forms passed startup smoke tests"
} finally {
    Remove-Item -LiteralPath $temp -Recurse -Force
}
