# Run from the repository root after building with OCB.
param([Parameter(Mandatory)][string]$BinDir)
$ErrorActionPreference = 'Stop'
$dir = New-Item -ItemType Directory -Path "_build/test-$([guid]::NewGuid())"
$servers = @()
function Wait-LocalPort([int]$Port, $Process) {
    for ($i=0; $i -lt 120; $i++) {
        if ($Process.HasExited) { throw "Startup failed. See $dir" }
        $tcp = [Net.Sockets.TcpClient]::new()
        try { $tcp.Connect('127.0.0.1', $Port); return } catch { Start-Sleep -Milliseconds 250 }
        finally { $tcp.Dispose() }
    }
    throw "Timed out on port $Port"
}
function Read-Series([int]$Port) {
    $uri = "http://127.0.0.1:$Port/api/v1/export?match%5B%5D=%7B__name__%3D~%22service%3Aprobe%3Aavg%7Caggregate_result%22%7D"
    $body = (Invoke-WebRequest -UseBasicParsing -Uri $uri).Content
    if ($body -is [byte[]]) { $body = [Text.Encoding]::UTF8.GetString($body) }
    foreach ($line in ($body -split "\n")) {
        if (!$line.Trim()) { continue }
        $s = $line | ConvertFrom-Json
        $labels = ($s.metric.PSObject.Properties | Sort-Object Name | ForEach-Object { "$($_.Name)=$($_.Value)" }) -join ','
        for ($i=0; $i -lt $s.values.Count; $i++) { "$labels $($s.timestamps[$i]) $($s.values[$i])" }
    }
}
try {
    foreach ($port in 8428,18429,18428) {
        $probe = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,$port)
        $probe.Start()
        $probe.Stop()
    }
    Copy-Item examples/relabel.yaml -Destination "$dir/relabel.yaml"
    foreach ($port in 8428,18429) {
        $vmArgs = @("-httpListenAddr=127.0.0.1:$port","-storageDataPath=db$port","-memory.allowedBytes=128MB","-storage.minFreeDiskSpaceBytes=100MB","-loggerLevel=WARN")
        if ($port -eq 8428) { $vmArgs += "-relabelConfig=relabel.yaml" }
        $servers += Start-Process -FilePath "$BinDir/victoria-metrics-windows-amd64-prod.exe" -WorkingDirectory $dir.FullName -ArgumentList $vmArgs -WindowStyle Hidden -PassThru -RedirectStandardError "$dir/vm$port.log"
        Wait-LocalPort $port $servers[-1]
    }
    $servers += Start-Process -FilePath "_build/otelcol-vmalert.exe" -ArgumentList "--config=examples/collector.yaml" -WindowStyle Hidden -PassThru -RedirectStandardError "$dir/collector.log"
    Wait-LocalPort 18428 $servers[-1]
    $to = [DateTime]::UtcNow.AddMinutes(-5)
    $from = $to.AddMinutes(-5).ToString('yyyy-MM-ddTHH:mm:00Z')
    $end = $to.ToString('yyyy-MM-ddTHH:mm:00Z')
    foreach ($port in 18429,18428) {
        & "$BinDir/vmalert-windows-amd64-prod.exe" "-rule=examples/rules.yaml" "-datasource.url=http://127.0.0.1:18429" "-remoteWrite.url=http://127.0.0.1:$port" "-replay.timeFrom=$from" "-replay.timeTo=$end" "-replay.rulesDelay=0s" 2> "$dir/replay$port.log"
        if ($LASTEXITCODE) { throw "Replay failed. See $dir/replay$port.log" }
    }
    for ($i=0; $i -lt 20; $i++) {
        Start-Sleep -Seconds 1
        $direct = @(Read-Series 18429 | Sort-Object)
        $via = @(Read-Series 8428 | Sort-Object)
        if ($direct.Count -ge 10 -and ($direct -join '\n') -eq ($via -join '\n')) {
            $via
            Write-Output "Matched $($via.Count) samples"
            return
        }
    }
    Write-Host "Direct $($direct.Count) $($direct[0])"
    Write-Host "Collector $($via.Count) $($via[0])"
    throw "Round-trip mismatch. See $dir"
} finally {
    foreach ($p in $servers) { if (!$p.HasExited) { Stop-Process -InputObject $p } }
}
