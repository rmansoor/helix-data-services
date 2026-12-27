#!/bin/sh
# Packs powerbi/Helix into powerbi/target/Helix.mez (a zip of the connector's files).
set -e
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$here/target"
rm -f "$here/target/Helix.mez"
(cd "$here/Helix" && zip -q -X -r "$here/target/Helix.mez" .)
echo "built $here/target/Helix.mez"
