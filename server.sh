#!/bin/bash

OLD_PID=$(lsof -t -i:8000)

if [ -n "$OLD_PID" ]; then
    echo "Killing stale server on port 8000 (PID $OLD_PID)..."
    kill "$OLD_PID"
fi

cd "$(dirname "$0")"

PORT=8000
TIMEOUT_SECONDS=$((60 * 60))   # 1 hour

echo "Starting HTTP server on port $PORT..."

python3 -m http.server "$PORT" &
SERVER_PID=$!

sleep "$TIMEOUT_SECONDS"

if ps -p "$SERVER_PID" > /dev/null 2>&1; then
    echo "Timeout reached — stopping HTTP server (PID $SERVER_PID)..."
    kill "$SERVER_PID"
else
    echo "Server already stopped before timeout."
fi