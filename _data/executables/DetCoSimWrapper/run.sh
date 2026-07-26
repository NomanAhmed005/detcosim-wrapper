#!/bin/bash
# $1: scenario ID
# $2: simulator/wrapper instance ID

if [ "$#" -ne 2 ]; then
  echo "Usage: $0 <scenario-id> <instance-id>" >&2
  exit 2
fi

SCENARIOID="$1"
SIMID="$2"

SOURCE="${BASH_SOURCE[0]}"
while [ -h "$SOURCE" ]; do
  DIR="$(cd -P "$(dirname "$SOURCE")" >/dev/null 2>&1 && pwd)"
  SOURCE="$(readlink "$SOURCE")"
  [[ "$SOURCE" != /* ]] && SOURCE="$DIR/$SOURCE"
done

SCRIPT_DIR="$(cd -P "$(dirname "$SOURCE")" >/dev/null 2>&1 && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." >/dev/null 2>&1 && pwd)"

WRAPPER_DIR="$REPO_ROOT/DetCoSimWrapper"
LOGDIR="$WRAPPER_DIR/logs"
LOGFILE="$LOGDIR/${SCENARIOID}_${SIMID}.runlog"
WRAPPER_SCRIPT="$WRAPPER_DIR/detcosim_wrapper.py"

if [ ! -f "$WRAPPER_SCRIPT" ]; then
  echo "Error: wrapper script not found: $WRAPPER_SCRIPT" >&2
  exit 1
fi

mkdir -p "$LOGDIR" || exit 1
cd "$WRAPPER_DIR" || exit 1

# SimService starts this script with Runtime.exec() and waits for it.
# It does not continuously read stdout or stderr. Write output directly
# to a log file to avoid pipe-buffer blocking.
python3 "$WRAPPER_SCRIPT" "$SCENARIOID" "$SIMID" >"$LOGFILE" 2>&1
EXIT_CODE=$?

if [ "$EXIT_CODE" -eq 0 ]; then
  echo "Success: $SOURCE finished" >>"$LOGFILE"
else
  echo "Failure: $SOURCE exited with code $EXIT_CODE" >>"$LOGFILE"
fi

exit "$EXIT_CODE"