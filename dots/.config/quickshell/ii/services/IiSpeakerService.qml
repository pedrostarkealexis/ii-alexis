pragma Singleton
pragma ComponentBehavior: Bound

import QtQuick
import Quickshell
import qs.modules.common
import qs.services

/**
 * The phone as this PC's speaker over ii link, without a second-screen session: the link helper
 * captures the default output's monitor and sends it over its own socket. The PC keeps playing.
 *
 * Either side starts it (the phone's Speaker screen, or the Phone tab here, which makes the
 * phone ask), the helper arms it, and the link carries only the token: same shape as the
 * microphone. A second screen that takes the sound ends it, so the phone never plays it twice.
 */
Singleton {
    id: root

    readonly property bool enabled: Config.options?.iiTools?.speaker?.enable ?? true
    readonly property string activeDev: {
        if (!KdeConnectService.activeIsIi)
            return "";
        const active = String(KdeConnectService.activeDeviceId ?? "");
        if (active.startsWith("iitools:"))
            return active.slice(8);
        return String(IiLinkService.peers[0]?.id ?? "");
    }
    /// The ii tools phone in front can be the speaker.
    readonly property bool usable: (Config.options?.policies?.phone ?? 1) !== 0 && root.enabled
        && root.activeDev !== "" && IiLinkService.connections[root.activeDev] !== undefined
        && (IiLinkService.phoneCaps[root.activeDev] ?? []).includes("speaker")
    readonly property string source: {
        const name = String(Audio.sink?.name ?? "");
        return name !== "" ? `${name}.monitor` : "@DEFAULT_MONITOR@";
    }
    readonly property bool screenHasSound: PhoneScreenService.audioOn

    /// "idle" | "asking" | "starting" | "live"
    property string state: "idle"
    property string lastError: ""
    /// The phone listening (or asked to), or "" when none is.
    property string dev: ""
    property int sid: 0

    onSourceChanged: {
        if (root.state === "starting" || root.state === "live")
            IiLinkService.send({ op: "speaker", a: "source", source: root.source });
    }

    onEnabledChanged: {
        if (!root.enabled)
            root.stop();
    }

    onActiveDevChanged: {
        if (root.dev !== "" && root.activeDev !== "" && root.dev !== root.activeDev)
            root.stop();
    }

    onScreenHasSoundChanged: {
        if (root.screenHasSound && root.state !== "idle") {
            root.lastError = root._reasonMessage("busy");
            root.stop();
        }
    }

    /// Asks the phone to start (it posts a notification unless its Speaker screen is open).
    function request(): void {
        if (!root.usable || root.state !== "idle")
            return;
        root.lastError = "";
        if (root.screenHasSound) {
            root.lastError = root._reasonMessage("busy");
            return;
        }
        root.dev = root.activeDev;
        root.state = "asking";
        IiLinkService.sendTo(root.dev, { t: "speaker", a: "request" });
        askTimeout.restart();
    }

    Timer {
        id: askTimeout
        interval: 70000
        onTriggered: {
            if (root.state === "asking")
                root.stop();
        }
    }

    function stop(): void {
        const targetDev = root.dev;
        const wasArmed = root.state === "starting" || root.state === "live";
        root._reset();
        if (targetDev !== "" && IiLinkService.connections[targetDev] !== undefined)
            IiLinkService.sendTo(targetDev, { t: "speaker", a: "stop" });
        if (wasArmed)
            IiLinkService.send({ op: "speaker", a: "stop" });
    }

    function _reset(): void {
        askTimeout.stop();
        root.sid += 1;
        root.state = "idle";
        root.dev = "";
    }

    function _reasonMessage(reason: string): string {
        switch (reason) {
        case "timeout":
            return Translation.tr("The phone did not connect to the sound stream in time: keep ii tools open and try again");
        case "device":
            return Translation.tr("The PC's sound could not be captured: check that ffmpeg works and PipeWire is running");
        case "busy":
            return Translation.tr("The second screen is already playing the PC's sound");
        case "stopped":
        case "closed":
        case "":
            return "";
        default:
            return reason;
        }
    }

    function handleMessage(dev: string, m: var): void {
        if (m.asking !== undefined) {
            if (dev !== root.activeDev && dev !== root.dev)
                return;
            if (m.asking === true) {
                if (root.state === "idle") {
                    root.dev = dev;
                    root.state = "asking";
                }
                return;
            }
            if (root.state === "asking" && dev === root.dev)
                root._reset();
            if (String(m.reason ?? "") === "notifications")
                root.lastError = Translation.tr("Open the speaker in ii tools on the phone and press Start: its notifications are off, so it cannot ask you");
            return;
        }
        switch (String(m.a ?? "")) {
        case "start":
            if (!root.enabled) {
                IiLinkService.sendTo(dev, { t: "speaker", err: "disabled" });
                return;
            }
            if (root.screenHasSound || (root.state !== "idle" && root.dev !== dev && IiLinkService.connections[root.dev] !== undefined)) {
                IiLinkService.sendTo(dev, { t: "speaker", err: "busy" });
                return;
            }
            root._reset();
            root.lastError = "";
            root.dev = dev;
            root.state = "starting";
            IiLinkService.send({ op: "speaker", a: "arm", dev: dev, sid: root.sid, source: root.source });
            return;
        case "stop":
            if (dev !== root.dev)
                return;
            root._reset();
            IiLinkService.send({ op: "speaker", a: "stop" });
            return;
        }
    }

    /// A live stream has its own socket and survives the link dropping, as the microphone's does;
    /// unpairing ends it in the helper.
    function handleDisconnect(dev: string): void {
        if (dev === root.dev && root.state !== "idle" && root.state !== "live")
            root.stop();
    }

    function handleEvent(ev: var): void {
        if (Number(ev?.sid ?? -1) !== root.sid || root.dev === "")
            return;
        switch (String(ev.ev ?? "")) {
        case "speaker":
            IiLinkService.sendTo(root.dev, { t: "speaker", state: "ready", token: String(ev.token ?? "") });
            return;
        case "speakerLive":
            root.state = "live";
            return;
        case "speakerEnd":
            IiLinkService.sendTo(root.dev, { t: "speaker", state: "stopped", reason: String(ev.reason ?? "") });
            root.lastError = root._reasonMessage(String(ev.reason ?? ""));
            root._reset();
            return;
        }
    }
}
