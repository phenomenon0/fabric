#!/usr/bin/env python3
"""Class-D window: OS screen-cast consent flow + bounded local capture.
Run from a terminal in the GRAPHICAL session. Two pickers: choose a screen
(Share), then allow screen sharing (Allow/Share). Handles the portal's async
Request/Response flow. Writes evidence + a 6s capture on success.
"""
import subprocess, sys, time, os, hashlib, datetime
import gi
gi.require_version("Gio", "2.0")
gi.require_version("GLib", "2.0")
from gi.repository import Gio, GLib

E = os.path.expanduser("~/Documents/Project/fabric/docs/evidence/phase1-measurements/window")
os.makedirs(E, exist_ok=True)
TS = datetime.datetime.now(datetime.timezone.utc).strftime("%H%M%SZ")
bus = Gio.bus_get_sync(Gio.BusType.SESSION, None)
portal = Gio.DBusProxy.new_sync(bus, Gio.DBusProxyFlags.NONE, None,
    "org.freedesktop.portal.Desktop", "/org/freedesktop/portal/desktop",
    "org.freedesktop.portal.ScreenCast", None)
ml = GLib.MainLoop()
results = {}

def call(method, sig, *args):
    return portal.call_sync(method, GLib.Variant(sig, args),
                            Gio.DBusCallFlags.NONE, 30000, None)

def wait_request(reqpath, label):
    """Block until the Request object emits Response; return (code, results)."""
    done = {}
    proxy = Gio.DBusProxy.new_sync(bus, Gio.DBusProxyFlags.NONE, None,
        "org.freedesktop.portal.Desktop", reqpath, "org.freedesktop.portal.Request", None)
    def on_sig(_proxy, _sender, _sig, params):
        code, res = params.unpack()
        done["code"], done["res"] = code, res
        ml.quit()
    proxy.connect("g-signal", on_sig)
    deadline = time.time() + 120
    while "code" not in done and time.time() < deadline:
        while GLib.MainContext.default().iteration(False):
            pass
        time.sleep(0.1)
    if "code" not in done:
        print(f"TIMEOUT waiting {label}")
        sys.exit(3)
    print(f"{label}: code={done['code']} res={done['res']}")
    if done["code"] != 0:
        print(f"{label} DENIED/ERROR (code {done['code']})")
        sys.exit(1)
    return done["res"]

def request_for(path, token, res):
    if "handle_token" in res and res["handle_token"] != token:
        return None
    return path

print(f"=== consent flow {TS} ===")
# CreateSession (async via request)
session_tok = "sess1"
handle_tok = "creat1"
ret = call("CreateSession", "(a{sv})", {"handle_token": GLib.Variant("s", handle_tok),
                                        "session_handle_token": GLib.Variant("s", session_tok)})
reqpath = ret[0]
print(f"create request: {reqpath} (picker 1 may appear now)")
res = wait_request(reqpath, "create")
# session handle arrives in res['session_handle']
sess = res.get("session_handle")
if not sess:
    print("no session_handle in create response")
    sys.exit(2)
print(f"session: {sess}")

# SelectSources (monitor, single) - picker 2
sel_tok = "sel1"
ret = call("SelectSources", "(oa{sv})", sess,
           {"types": GLib.Variant("u", 1),
            "multiple": GLib.Variant("b", False)})
reqpath = ret[0]
print(f"select request: {reqpath} (choose a screen, click Share)")
wait_request(reqpath, "select")

# Start - returns streams a{sv} with 'streams'
ret = call("Start", "(osa{sv})", sess, "",
           {"handle_token": GLib.Variant("s", "start1")})
reqpath = ret[0]
res = wait_request(reqpath, "start")
streams = res.get("streams", [])
if not streams:
    print("no streams in start response")
    sys.exit(2)
node_id = streams[0][0]
print(f"pipewire node: {node_id}")

out = os.path.join(E, f"consent-capture-{TS}.mkv")
print(f"capturing 6s to {out} ...")
r = subprocess.run(["timeout", "-s", "INT", "12", "gst-launch-1.0", "-q", "-e",
    "pipewiresrc", f"path={node_id}", "!",
    "videoconvert", "!", "video/x-raw,format=I420", "!", "videorate", "!",
    "video/x-raw,framerate=15/1", "!", "x264enc", "tune=zerolatency",
    "speed-preset=ultrafast", "!", "matroskamux", "!",
    "filesink", f"location={out}"], capture_output=True, text=True)
print(f"capture exit: {r.returncode}")
if os.path.exists(out):
    st = os.stat(out)
    h = hashlib.sha256(open(out, "rb").read()).hexdigest()
    print(f"size_bytes={st.st_size}")
    print(f"sha256={h}")
print("=== done ===")
