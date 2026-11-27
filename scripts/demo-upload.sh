#!/bin/sh
# Uses a valid tiny PNG so the whole demo works without finding an image first.
set -eu
cd "$(dirname "$0")/.."
mkdir -p .tools
cp testdata/demo.png .tools/demo.png

# New fixture version needs a new default key; old keys may refer to the broken PNG.
key=${1:-demo-upload-v2-1}
caption=${2:-My first image}
base_url=${SIS2_BASE_URL:-http://localhost:8080}
# Owners must now exist. Derive a short stable username from the demo key so
# repeating this script also replays user creation rather than failing UNIQUE.
user_body=$(python3 -c 'import hashlib,json,sys; key=sys.argv[1]; print(json.dumps({"username":"demo-"+hashlib.sha256(key.encode()).hexdigest()[:20],"idempotency_key":key+"-owner"}))' "$key")
user=$(curl --fail-with-body --silent --show-error "$base_url/v1/users" \
  -H 'Content-Type: application/json' --data-binary "$user_body")
owner_id=$(printf '%s' "$user" | python3 -c 'import json,sys; print(json.load(sys.stdin)["user"]["user_id"])')
curl --fail-with-body "$base_url/v1/images/upload" \
  -H "Idempotency-Key: $key" \
  -F "owner_id=$owner_id" -F "caption=$caption" \
  -F 'image=@.tools/demo.png'
echo
