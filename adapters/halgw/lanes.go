package halgw

// MethodContract is the policy metadata that the device wire cannot provide.
// Door/mode are checked before dispatch; risk/side-effect are copied to the
// Fabric advert; approval_required is intentionally explicit for privacy and
// destructive operations instead of inferred from a method prefix.
type MethodContract struct {
	Supported        bool
	Door             string
	Mode             string
	Risk             string
	SideEffect       string
	ApprovalRequired bool
	Lease            string
	BootFence        string
}

const (
	ModeQuery   = "query"
	ModeCommand = "command"
	ModeAdmin   = "admin"
	ModeStream  = "stream"
)

func ContractOf(method string) MethodContract {
	supported := method == "input.subscribe" || query[method] || admin[method] || known[method]
	mode := ModeCommand
	switch {
	case method == "input.subscribe":
		mode = ModeStream
	case query[method]:
		mode = ModeQuery
	case admin[method]:
		mode = ModeAdmin
	}
	door := "hal"
	if renderMethod[method] {
		door = "render"
	} else if cameraMethod[method] {
		door = "cam"
	}
	c := MethodContract{
		Supported: supported,
		Door:      door, Mode: mode, Risk: "medium_write",
		SideEffect: "external", Lease: "none", BootFence: "optional",
	}
	if mode == ModeQuery {
		c.Risk, c.SideEffect, c.BootFence = "read_only", "none", "optional"
	} else if mode == ModeCommand {
		c.BootFence = "conditional"
	} else if mode == ModeAdmin {
		c.Risk, c.SideEffect, c.ApprovalRequired, c.BootFence = "dangerous", "destructive", true, "conditional"
	} else if mode == ModeStream {
		c.Risk, c.SideEffect, c.BootFence = "read_only", "stream", "optional"
	}
	if method == "record" {
		c.Mode, c.Risk, c.SideEffect, c.ApprovalRequired, c.BootFence = ModeAdmin, "dangerous", "privacy_capture", true, "conditional"
	}
	if method == "wallconfig" {
		c.Risk, c.SideEffect, c.Lease = "high_write", "presentation", "presentation"
	}
	if c.Mode == ModeStream {
		c.ApprovalRequired = false
	}
	return c
}

// The verb table. It is data and not a heuristic on the name because the
// consequence of getting one wrong is a reboot nobody approved, and because
// the fleet's own descriptors carry no read/write flag to derive it from
// (host/halgw/halgw.py's _m() is name + doc + args).
//
// The source is host/hal/halmap.json, the fleet's machine-generated map, and
// NOT halgw's HAL_BASELINE lists: those are the fallback halgw serves when a
// device will not describe itself, so they are a subset. halgw's /call passes
// any method string through to the device, which means a verb missing from the
// baseline is still dispatchable — it just would not have been classified here.
//
// Membership is asserted for the safe lanes only. Everything else — including
// every verb this table has never heard of — is device.admin, so a firmware
// that grows a verb tomorrow is gated rather than silently runnable. That is
// the same fail-closed reading worker.NeedsApproval takes of an unknown risk
// string.
//
// Deliberately absent, and correct as device.admin by the default: `gesture`
// and `intent` are unsolicited server pushes rather than callable verbs, and
// `auth`/`hello` are the per-connection handshakes halgw's own transport owns.

// query is read-only and idempotent: nothing it does is visible on the glass
// or on the device's state, so a lost lease may re-run it.
var query = map[string]bool{
	// nodehald :7473
	"time.now": true, "power.status": true, "network.status": true,
	"system.info": true, "thermal.status": true, "camera.list": true,
	"sensors.all": true, "sensors.device": true, "sensors.motion": true,
	"apps.list": true, "apps.frontmost": true, "media.status": true,
	"mesh.status": true, "mesh.peers": true, "mesh.role": true,
	"hal.describe":      true,
	"springboard.icons": true, "springboard.viewdump": true,
	"springboard.touchprobe": true,
	"viz.introspect":         true, "viz.ping": true, "viz.status": true,
	// viz.screenshot and capture read framebuffers. capture stalls the render
	// loop ~535ms (research/08) — expensive, but it changes nothing, and cost
	// is not what this lane is about.
	"viz.screenshot": true,
	// vizspring passive reads: audio.status deliberately never calls
	// setCategory/setActive, and stream.status reads the cast lane's counters.
	"audio.status": true, "stream.status": true,
	// noderender :7474
	"ping": true, "stats": true, "fxlist": true, "capture": true,
	"capture.gl": true,
	"asset.has":  true, "asset.stats": true, "polltouch": true,
	// vizapphost
	"state.get": true,
	// vizvim
	"status": true, "camera_controls": true, "effects": true,
}

// admin is destructive, lease-touching, or an escalation. §14 gates the whole
// lane (RiskDangerous + SideEffectDestructive), so these verbs reach hardware
// only through Submit + a human's Resume.
var admin = map[string]bool{
	// The connection dies with it, and Invariant XII's own example.
	"system.reboot": true,
	"apps.kill":     true,
	// A relay carries an ARBITRARY verb to a peer over the mesh, so it is every
	// other verb in this table wearing a different name. It cannot be safer
	// than the most dangerous thing it can carry.
	"mesh.relay": true,
	// viz.invoke is the same argument on one device instead of the mesh: an
	// arbitrary {class, selector} against SpringBoard, and halmap calls it "the
	// general escape hatch". Anything it invokes runs in SpringBoard's crash
	// domain, so a bad selector takes the wall down with it.
	"viz.invoke": true,
	// Arbitrary JS in the app page — halmap's own words are "full diagnostic
	// backdoor". Same class as viz.invoke, one layer up.
	"eval": true,
	// Rides the SpringBoard-wide sendEvent: swizzle and sends every touch up
	// the video socket. halmap: "an unasked-for on is a finger-keylogger."
	"stream.touch": true,
	// Schedules an arbitrary future call — the same argument, displaced in time,
	// and past the point where anything here can still refuse it.
	"schedule": true,
	// A modal alert steals noderender's foreground and wedges the renderer
	// (7474 stops answering until it is dismissed), which takes down a running
	// wall.
	"springboard.testalert": true,
	// fleethub owns the presentation lease on every pad and renews it every
	// ~30s. halgw connects as "halgw" and never acquires or steals; routing a
	// lease verb through the fabric is an operator decision, not a task.
	"lease.acquire": true, "lease.release": true, "lease.renew": true,
	"lease.steal": true,
	// Drops staged assets a running scene is still referencing.
	"asset.evict": true,
}

// LaneOf is the capability name that may carry method. Exported because it is
// the answer to "why did that come back SCHEMA_MISMATCH", and a caller that
// builds a request should not have to guess.
//
// There is no prefix rule. `lease.*` and `system.*` each split across two lanes
// — system.reboot is admin, system.wake is the first step of the documented
// foreground-wedge recovery — and an unrecognised member of either family
// already lands on device.admin through the default, which is the same answer a
// prefix rule would have given it.
func LaneOf(method string) string {
	switch {
	case method == "input.subscribe":
		return CapStream
	case query[method]:
		return CapQuery
	case admin[method]:
		return CapAdmin
	case known[method]:
		return CapCommand
	default:
		return CapAdmin
	}
}

// known is every remaining verb halmap lists. Writing them out — rather than
// making device.command the default — is what makes an unknown verb land on the
// gated lane instead of the running one.
var known = map[string]bool{
	// nodehald
	"app.open": true, "apps.launch": true, "audio.setVolume": true,
	"display.setBrightness": true, "power.keepawake": true, "ui.notify": true,
	"media.stage": true, "media.play": true, "media.stop": true,
	"input.tap": true, "input.swipe": true, "input.uitap": true,
	"input.uiswipe":             true,
	"springboard.dismissalerts": true, "springboard.taptarget": true,
	// vizspring display state. Reversible, and system.wake is the first step of
	// the wedge recovery (wake + dismissalerts + launch) — gating it would put a
	// human in front of the recipe for an unattended wall.
	"system.wake": true, "system.lock": true, "system.unlock": true,
	// vizspring cast lane. stream.touch is NOT here; it is on admin.
	"stream.view": true, "stream.stop": true,
	// noderender
	"scene": true, "scene.prepare": true, "scene.present": true,
	"asset.put": true, "touch": true,
	"wallconfig": true,
	// vizapphost — app.launch is manifest-gated on the device (a missing or
	// mismatched viz.app.json refuses), so it cannot reach arbitrary code.
	"app.launch": true, "state.patch": true, "event": true,
	// vizvim — the 'C' verbs that reach the CC3000e over its own control lane
	"camera": true, "camera_set": true, "ptz": true, "look": true,
	"open": true, "set": true, "add": true, "remove": true,
	"record": true,
}

var renderMethod = map[string]bool{
	"ping": true, "stats": true, "fxlist": true, "capture": true,
	"capture.gl": true, "asset.has": true, "asset.put": true,
	"asset.evict": true, "asset.stats": true, "polltouch": true,
	"scene": true, "scene.prepare": true, "scene.present": true,
	"wallconfig": true, "touch": true, "input.subscribe": true,
	"lease.acquire": true, "lease.release": true, "lease.renew": true,
	"lease.steal": true,
}

var cameraMethod = map[string]bool{
	"status": true, "camera_controls": true, "effects": true, "record": true,
	"camera": true, "camera_set": true, "ptz": true, "look": true,
	"open": true, "set": true, "add": true, "remove": true,
}
