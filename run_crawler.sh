#!/usr/bin/env bash
set -euo pipefail

# Resolve the repo directory from the script's own location
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Cron has a minimal PATH, so make sure uv is findable
export PATH="$HOME/.local/bin:$PATH"

LOG_DIR="$REPO_DIR/logs/wrapper"
mkdir -p "$LOG_DIR"

LOG_FILE="$LOG_DIR/cron_$(date +%Y-%m-%d_%H-%M-%S).log"
echo "Logging to: $LOG_FILE"

cd "$REPO_DIR"
uv run --project "$REPO_DIR" -m crawler.crawler >> "$LOG_FILE" 2>&1