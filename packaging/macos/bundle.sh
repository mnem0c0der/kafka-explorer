#!/usr/bin/env bash
# Builds "Kafka Explorer.app" from a release binary and zips it.
# Usage: packaging/macos/bundle.sh <binary> <version> <output.zip>
set -euo pipefail
binary=$1
version=$2
output=$3
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
work=$(mktemp -d)
app="$work/Kafka Explorer.app"
mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources"
cp "$binary" "$app/Contents/MacOS/kafka-explorer"
cp "$root/assets/icon.icns" "$app/Contents/Resources/AppIcon.icns"
sed "s/__VERSION__/$version/g" "$here/Info.plist" > "$app/Contents/Info.plist"
# Ad-hoc signature: Apple Silicon refuses to run unsigned code.
codesign --force --deep --sign - "$app"
rm -f "$output"
ditto -c -k --sequesterRsrc --keepParent "$app" "$output"
rm -rf "$work"
echo "$output"
