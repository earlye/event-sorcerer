#!/usr/bin/env bash
# Prints the UTC timestamp (YYYY-MM-DDTHH:MM:SSZ) that is <window_hours> hours
# plus <tolerance_minutes> minutes before now. The scheduled Jepsen run passes it
# as `since` to the GitHub commits API, to ask whether the default branch has
# a commit in the window. The tolerance absorbs clock skew, runner start delay
# and cron jitter. The API call stays in the workflow; this script only does
# the date arithmetic, so that it can be tested without a network.
#
# Usage: commits-in-window.sh <window_hours> <tolerance_minutes> [now_epoch]
# now_epoch is for tests. Without it the script uses the current time.
set -euo pipefail

usage() {
    echo "usage: commits-in-window.sh <window_hours> <tolerance_minutes> [now_epoch]" >&2
    exit 2
}

[[ $# -ge 2 && $# -le 3 ]] || usage
for arg in "$@"; do
    [[ "$arg" =~ ^[0-9]+$ ]] || usage
done

window_hours="$1"
tolerance_minutes="$2"
now="${3:-$(date -u +%s)}"
since=$(( now - window_hours * 3600 - tolerance_minutes * 60 ))

# GNU date (GitHub runners) takes -d @EPOCH; BSD date (macOS) takes -r EPOCH.
fmt='+%Y-%m-%dT%H:%M:%SZ'
date -u -d "@$since" "$fmt" 2>/dev/null || date -u -r "$since" "$fmt"
