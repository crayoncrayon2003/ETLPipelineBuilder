#!/usr/bin/env bash

set -e

cd "$(dirname "$0")"

node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 26) { console.error(`Node.js 26 or later is required. Current version: ${process.versions.node}`); process.exit(1); }'

npm ci
npm run build-linux-AppImage
