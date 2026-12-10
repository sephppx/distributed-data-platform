#!/bin/bash

set -euo pipefail

KIBANA_URL="${KIBANA_URL:-http://kibana:5601}"
KIBANA_PUBLIC_URL="${KIBANA_PUBLIC_URL:-http://localhost:5603}"
SAVED_OBJECTS_FILE="${SAVED_OBJECTS_FILE:-/setup/saved-objects.ndjson}"
MAX_RETRIES="${MAX_RETRIES:-60}"
RETRY_INTERVAL="${RETRY_INTERVAL:-5}"
NODE_BIN="/usr/share/kibana/node/default/bin/node"

if [[ ! -r "$SAVED_OBJECTS_FILE" ]]; then
    echo "Error: saved objects file not found or unreadable." >&2
    exit 1
fi

echo "Waiting for Kibana at ${KIBANA_URL}..."

ready=false

for ((i=1; i<=MAX_RETRIES; i++)); do
    if curl -fsS --max-time 10 "${KIBANA_URL}/api/status" |
        "$NODE_BIN" -e '
            const data = JSON.parse(require("fs").readFileSync(0, "utf8"));
            process.exit(data.status?.overall?.level === "available" ? 0 : 1);
        ' 2>/dev/null; then
        ready=true
        break
    fi

    echo "Attempt ${i}/${MAX_RETRIES}: Kibana not ready."

    sleep "$RETRY_INTERVAL"
done

if [[ "$ready" != "true" ]]; then
    echo "Error: Kibana did not become available." >&2
    exit 1
fi

echo "Kibana is ready."
echo "Importing ${SAVED_OBJECTS_FILE}..."

response=$(curl -fsS --max-time 120 \
    -X POST "${KIBANA_URL}/api/saved_objects/_import?overwrite=true" \
    -H "kbn-xsrf: true" \
    --form "file=@${SAVED_OBJECTS_FILE}")

printf '%s' "$response" | "$NODE_BIN" -e '
    const data = JSON.parse(require("fs").readFileSync(0, "utf8"));

    if (data.success !== true) {
        console.error("Saved objects import failed:");
        console.error(JSON.stringify(data, null, 2));
        process.exit(1);
    }

    console.log(`Successfully imported ${data.successCount} saved objects.`);
'

echo "Dashboards: ${KIBANA_PUBLIC_URL}/app/dashboards"
