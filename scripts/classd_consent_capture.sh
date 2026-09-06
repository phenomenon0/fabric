#!/usr/bin/env bash
# Class-D window step 2/3: OS screen-cast consent flow + bounded local capture.
# RUN THIS FROM A TERMINAL IN YOUR GRAPHICAL SESSION (not the agent session).
# Expect two GNOME pickers: choose a screen, then allow sharing.
set -u
E="$HOME/Documents/Project/fabric/docs/evidence/phase1-measurements/window"
mkdir -p "$E"
TS=$(date -u +%H:%M:%SZ)
echo "=== consent flow $TS ==="

S=$(gdbus call --session --dest org.freedesktop.portal.Desktop \
  --object-path /org/freedesktop/portal/desktop \
  --method org.freedesktop.portal.ScreenCast.CreateSession \
  "{'handle_token': <'ct1'>, 'session_handle_token': <'sct1'>}" 2>&1)
echo "create: $S"
SID=$(printf '%s' "$S" | grep -oE '/org/freedesktop/portal/desktop/session/[^)]*' | head -1)
[ -n "$SID" ] || { echo "ABORT: no session (denied or error)"; exit 1; }
echo "session id: $SID"

echo "select: (picker 1 - choose a screen, click Share)"
R=$(gdbus call --session --dest org.freedesktop.portal.Desktop \
  --object-path /org/freedesktop/portal/desktop \
  --method org.freedesktop.portal.ScreenCast.SelectSources \
  "$SID" "{'types': <u 1>, 'multiple': <b false>}" 2>&1)
echo "select: $R"

echo "start: (picker 2 - allow screen sharing)"
P=$(gdbus call --session --dest org.freedesktop.portal.Desktop \
  --object-path /org/freedesktop/portal/desktop \
  --method org.freedesktop.portal.ScreenCast.Start \
  "$SID" "{'handle_token': <'ct1'>}" 2>&1)
echo "start: $P"
NODE=$(printf '%s' "$P" | grep -oE '<uint32 [0-9]+>' | head -1 | grep -oE '[0-9]+')
[ -n "$NODE" ] || { echo "ABORT: no stream node (denied or error)"; exit 1; }
echo "pipewire node: $NODE"

OUT="$E/consent-capture-$TS.mp4"
echo "capturing 6s from node $NODE to $OUT ..."
timeout 8 gst-launch-1.0 -q pipewiresrc path="$NODE" ! \
  videoconvert ! video/x-raw,format=I420 ! videorate ! video/x-raw,framerate=15/1 ! \
  x264enc tune=zerolatency speed-preset=ultrafast ! mp4mux ! \
  filesink location="$OUT" 2>&1 | tail -2
echo "capture exit: $?"
ls -l "$OUT" 2>/dev/null && sha256sum "$OUT"
echo "=== done $TS ==="
