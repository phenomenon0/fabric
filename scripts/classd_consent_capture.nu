#!/usr/bin/env nu
# Class-D window: OS screen-cast consent flow (Nushell runner).
# Run from a terminal in your GRAPHICAL session.
# Expect two pickers: choose a screen (Share), then allow sharing (Allow).

print "(class D) consent flow — running the async python client"
print "(watch for pickers; grant Share/Allow on both)"
python3 ~/Documents/Project/fabric/scripts/classd_consent_capture.py

# --- Manual alternative (interactive, step by step) --------------------------
# If you prefer to drive it yourself and read each picker, run these in order.
# Note: the portal answers asynchronously via a Request object, so the manual
# path is: run CreateSession, then poll the request's Response with:
#
#   ^gdbus monitor --session --dest org.freedesktop.portal.Desktop
#
# in a second pane while you run the calls below in this one.

# 1) create session (returns a request path, e.g. /org/freedesktop/portal/desktop/request/1_9999/ct1)
#    ^gdbus call --session --dest org.freedesktop.portal.Desktop --object-path /org/freedesktop/portal/desktop --method org.freedesktop.portal.ScreenCast.CreateSession "{'handle_token': <'ct1'>, 'session_handle_token': <'sct1'>}"
#
# 2) picker 1: choose the screen, click Share
#    (after the monitor shows Response code=0 with session_handle, continue)
#
# 3) select sources + picker 2 (Allow):
#    ^gdbus call --session --dest org.freedesktop.portal.Desktop --object-path /org/freedesktop/portal/desktop --method org.freedesktop.portal.ScreenCast.SelectSources '<SESSION_PATH>' "{'types': <u 1>, 'multiple': <b false>}"
#    ^gdbus call --session --dest org.freedesktop.portal.Desktop --object-path /org/freedesktop/portal/desktop --method org.freedesktop.portal.ScreenCast.Start '<SESSION_PATH>' "{'handle_token': <'ct1'>}"
#
# 4) capture the returned pipewire node:
#    ^timeout 9 ^gst-launch-1.0 -q pipewiresrc path=<NODE> ! videoconvert ! video/x-raw,format=I420 ! videorate ! video/x-raw,framerate=15/1 ! x264enc tune=zerolatency speed-preset=ultrafast ! mp4mux ! filesink location=~/Documents/Project/fabric/docs/evidence/phase1-measurements/window/consent-manual.mp4
