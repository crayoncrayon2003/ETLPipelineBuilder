$ErrorActionPreference = "Stop"

Set-Location $PSScriptRoot

$nodeVersion = node -p "process.versions.node"
$nodeParts = $nodeVersion.Split(".")
if ([int]$nodeParts[0] -lt 26) {
    throw "Node.js 26 or later is required. Current version: $nodeVersion"
}

npm ci
npm run build-win-exe
