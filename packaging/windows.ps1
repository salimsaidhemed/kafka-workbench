$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$version = (python -c "from version import APP_VERSION; print(APP_VERSION)").Trim()
if ($LASTEXITCODE -ne 0) { throw "Version lookup failed" }
New-Item -ItemType Directory -Force artifacts | Out-Null
Compress-Archive -Path 'dist/KafkaWorkbench' -DestinationPath "artifacts/Kafka-Workbench-$version-windows-x64-portable.zip" -Force
$compiler = Get-Command ISCC.exe -ErrorAction SilentlyContinue
if ($compiler) {
    $iscc = $compiler.Source
} else {
    $iscc = "${env:ProgramFiles(x86)}\Inno Setup 6\ISCC.exe"
}
if (-not (Test-Path $iscc)) {
    choco install innosetup -y --no-progress
    if ($LASTEXITCODE -ne 0) { throw "Inno Setup installation failed" }
}
if (-not (Test-Path $iscc)) { throw "Inno Setup compiler not found: $iscc" }
& $iscc "/DAppVersion=$version" "packaging/windows.iss"
if ($LASTEXITCODE -ne 0) { throw "Inno Setup compiler failed" }
