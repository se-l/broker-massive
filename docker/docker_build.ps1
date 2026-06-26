$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$projectRoot = Resolve-Path (Join-Path $scriptDir "..")
$imageBase = "sebastianluen/broker-massive"
$environments = @("dev")

foreach ($environment in $environments) {
    docker buildx build `
        -f (Join-Path $scriptDir "Dockerfile") `
        -t ("{0}:{1}" -f $imageBase, $environment) `
        $projectRoot

    if ($LASTEXITCODE -ne 0) {
        throw ("docker build failed for tag '{0}:{1}'" -f $imageBase, $environment)
    }
}

Write-Host "Build completed for tags: $($environments -join ', ')"