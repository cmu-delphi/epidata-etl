#!/bin/bash
# Schedule tools/stlt_scheduled.py with launchd on this Mac (docs/STLT_LOCAL_SCHEDULE.md).
#
#   tools/stlt_schedule/install.sh             install or update the job, and load it
#   tools/stlt_schedule/install.sh --remove    unload and delete it
#
# The job runs every three hours (02:00, 05:00, ... 23:00 local time) from the checkout this script is
# in, on whatever is checked out there when it fires. Run it from the schedule's own clone
# (~/stlt-local/epidata-etl), not from a working checkout. launchd runs a slot missed while the Mac slept once on wake;
# a slot missed while it was off is skipped, and the next run catches up.
set -euo pipefail

LABEL="edu.cmu.delphi.stlt-local"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
LOG_DIR="$HOME/Library/Logs/StltLocal"
UV="$(command -v uv)"

launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
if [ "${1:-}" = "--remove" ]; then
    rm -f "$PLIST"
    echo "removed $LABEL"
    exit 0
fi

mkdir -p "$LOG_DIR" "$(dirname "$PLIST")"
slots=""
for hour in 2 5 8 11 14 17 20 23; do
    slots+="        <dict><key>Hour</key><integer>$hour</integer><key>Minute</key><integer>0</integer></dict>
"
done

cat > "$PLIST" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key><string>$LABEL</string>
    <key>ProcessType</key><string>Background</string>
    <key>WorkingDirectory</key><string>$REPO</string>
    <key>ProgramArguments</key>
    <array>
        <!-- caffeinate -i keeps the Mac from idle-sleeping until the run ends. -->
        <string>/usr/bin/caffeinate</string><string>-i</string>
        <string>$UV</string><string>run</string><string>--quiet</string>
        <string>python</string><string>tools/stlt_scheduled.py</string>
    </array>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key><string>$(dirname "$UV"):/usr/local/bin:/usr/bin:/bin</string>
        <key>STLT_SCHEDULED</key><string>1</string>
    </dict>
    <key>StartCalendarInterval</key>
    <array>
$slots    </array>
    <key>StandardOutPath</key><string>$LOG_DIR/scheduled.log</string>
    <key>StandardErrorPath</key><string>$LOG_DIR/scheduled.log</string>
</dict>
</plist>
PLIST

plutil -lint "$PLIST" >/dev/null
launchctl bootstrap "gui/$(id -u)" "$PLIST"
echo "installed $LABEL: every 3 hours from $REPO"
echo "run log: ${STLT_LOCAL_DIR:-$HOME/stlt-local}/runs/runs.jsonl   output: $LOG_DIR/scheduled.log"
