$mount = "C:\projects\sa_weather_pipeline:/app"
$cache = "sa-ivy-cache:/root/.ivy2.5.2"
$steps = @("ingest_bronze", "ingest_recent", "build_silver", "build_gold", "checks")
foreach ($s in $steps) {
    Write-Host "=== $s ==="
    docker run --rm -v $mount -v $cache sa-weather-pipeline python "src/$s.py"
    if ($LASTEXITCODE -ne 0) { Write-Host "FAILED at $s"; exit 1 }
}
Write-Host "Pipeline finished OK"
