import json
import os
import socket
import threading
import time
from datetime import datetime
from flask import Flask, jsonify, render_template, request
from flask_sock import Sock

app = Flask(__name__)
sock = Sock(app)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")

PORT = int(os.environ.get("PORT", "5000"))
DISCOVERY_UDP_PORT = int(os.environ.get("DISCOVERY_UDP_PORT", "5005"))

DEFAULT_QUOTES = [
    "Curiosity matters more than memorized facts. - Albert Einstein",
    "Simplicity is the ultimate sophistication. - Leonardo da Vinci",
    "Small consistent steps move mountains. - Chinese Proverb",
]

DEFAULT_FACES = [
    "neutral", "happy", "sad", "angry", "surprised", "curious",
    "shocked", "sleepy", "love", "wink", "giggle", "focused",
    "smug", "dizzy", "excited", "skeptical",
]

DEFAULT_STATE = {
    "connected": False,
    "wifi_connected": False,
    "ssid": "—",
    "ip": "—",
    "rssi": 0,
    "voltage": 0.0,
    "current": 0.0,
    "uptime": 0,
    "emotion": "neutral",
    "mode": "auto",
    "led": False,
    "buttons_pressed": 0,
    "quotes": list(DEFAULT_QUOTES),
    "history": [],
    "favorites": [],
    "telemetry": [],
}

state_lock = threading.Lock()
browser_clients = set()
esp32_clients = set()
clients_lock = threading.Lock()


def load_persistence():
    data = {"quotes": list(DEFAULT_QUOTES), "history": [], "favorites": [], "led": False, "mode": "auto", "emotion": "neutral"}
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                saved = json.load(f)
            if isinstance(saved, dict):
                for k in ("quotes", "history", "favorites"):
                    if isinstance(saved.get(k), list):
                        data[k] = saved[k]
                if "led" in saved:
                    data["led"] = bool(saved["led"])
                if saved.get("mode") in ("auto", "clock"):
                    data["mode"] = saved["mode"]
                if saved.get("emotion") in DEFAULT_FACES:
                    data["emotion"] = saved["emotion"]
        except Exception:
            pass
    return data


def save_persistence(state):
    tmp = CONFIG_PATH + ".tmp"
    payload = {
        "quotes": state["quotes"],
        "history": state["history"][-100:],
        "favorites": state["favorites"],
        "led": state["led"],
        "mode": state["mode"],
        "emotion": state["emotion"],
    }
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    os.replace(tmp, CONFIG_PATH)


persisted = load_persistence()
state = dict(DEFAULT_STATE)
state["quotes"] = persisted["quotes"]
state["history"] = persisted["history"]
state["favorites"] = persisted["favorites"]
state["led"] = persisted["led"]
state["mode"] = persisted["mode"]
state["emotion"] = persisted["emotion"]
last_framebuffer = {"w": 128, "h": 64, "data": "00" * 1024}


def send_to_group(group, obj):
    raw = json.dumps(obj, ensure_ascii=False)
    dead = []
    with clients_lock:
        snapshot = list(group)
    for ws in snapshot:
        try:
            ws.send(raw)
        except Exception:
            dead.append(ws)
    if dead:
        with clients_lock:
            for ws in dead:
                group.discard(ws)


def broadcast_browsers(obj):
    send_to_group(browser_clients, obj)


def send_to_esp32(obj):
    send_to_group(esp32_clients, obj)


def append_history(quote_text, source="dashboard"):
    ts = datetime.now().strftime("%H:%M:%S")
    state["history"].insert(0, {"quote": quote_text, "source": source, "ts": ts})
    state["history"] = state["history"][:100]


def status_snapshot():
    return {
        "connected": state["connected"],
        "wifi_connected": state["wifi_connected"],
        "ssid": state["ssid"],
        "ip": state["ip"],
        "rssi": state["rssi"],
        "voltage": state["voltage"],
        "current": state["current"],
        "uptime": state["uptime"],
        "emotion": state["emotion"],
        "mode": state["mode"],
        "led": state["led"],
    }


def send_initial_browser_state(ws):
    with state_lock:
        st = status_snapshot()
        btn_cnt = state["buttons_pressed"]
        emotions = list(DEFAULT_FACES)
        quotes = list(state["quotes"])
        history = list(state["history"])
        favorites = list(state["favorites"])
        telemetry = list(state["telemetry"])
        fb = dict(last_framebuffer)

    messages = [
        {"type": "status", "data": st},
        {"type": "framebuffer", "w": fb["w"], "h": fb["h"], "data": fb["data"]},
        {"type": "button", "data": btn_cnt},
        {"type": "emotions_list", "data": emotions},
        {"type": "emotion", "data": st["emotion"]},
        {"type": "mode", "data": st["mode"]},
        {"type": "led", "data": st["led"]},
        {"type": "quotes_list", "data": quotes},
        {"type": "history", "data": history},
        {"type": "favorites", "data": favorites},
        {"type": "telemetry_graph", "data": telemetry},
    ]
    for m in messages:
        try:
            ws.send(json.dumps(m, ensure_ascii=False))
        except Exception:
            break


def udp_discovery_loop():
    sock_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock_udp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock_udp.bind(("", DISCOVERY_UDP_PORT))
    except Exception:
        return
    reply = f"COMPANION_WS:{PORT}".encode("utf-8")
    while True:
        try:
            data, addr = sock_udp.recvfrom(256)
            if data.strip() == b"DISCOVER_COMPANION":
                sock_udp.sendto(reply, addr)
        except Exception:
            time.sleep(0.5)


def handle_browser_message(msg):
    typ = msg.get("type", "")
    with state_lock:
        if typ == "get_status":
            return
        if typ == "push_quote":
            q = str(msg.get("data", "")).strip()
            if q:
                append_history(q, "dashboard")
                save_persistence(state)
                send_to_esp32({"type": "quote", "data": q})
                broadcast_browsers({"type": "history", "data": list(state["history"])})
                broadcast_browsers({"type": "toast", "level": "success", "message": "Quote pushed to ESP32"})
        elif typ == "push_emotion":
            emo = str(msg.get("data", "neutral")).strip()
            if emo in DEFAULT_FACES:
                state["emotion"] = emo
                save_persistence(state)
                send_to_esp32({"type": "emotion", "data": emo})
                broadcast_browsers({"type": "emotion", "data": emo})
        elif typ == "set_mode":
            mode = "clock" if msg.get("data") == "clock" else "auto"
            state["mode"] = mode
            save_persistence(state)
            send_to_esp32({"type": "set_mode", "data": mode})
            broadcast_browsers({"type": "mode", "data": mode})
        elif typ == "set_led":
            led_on = bool(msg.get("data", False))
            state["led"] = led_on
            save_persistence(state)
            send_to_esp32({"type": "set_led", "data": led_on})
            broadcast_browsers({"type": "led", "data": led_on})
            broadcast_browsers({
                "type": "toast",
                "level": "success",
                "message": f"Blue LED {'ON' if led_on else 'OFF'}",
            })
        elif typ == "set_wifi":
            ssid = str(msg.get("ssid", "")).strip()
            password = str(msg.get("password", ""))
            if ssid:
                send_to_esp32({"type": "set_wifi", "ssid": ssid, "password": password})
                broadcast_browsers({"type": "toast", "level": "info", "message": f"Sent Wi-Fi: {ssid}"})
        elif typ == "set_quotes":
            quotes = [str(x).strip() for x in (msg.get("quotes") or []) if str(x).strip()]
            state["quotes"] = quotes
            save_persistence(state)
            broadcast_browsers({"type": "quotes_list", "data": list(state["quotes"])})
        elif typ == "toggle_favorite":
            q = str(msg.get("data", "")).strip()
            if q:
                if q in state["favorites"]:
                    state["favorites"].remove(q)
                else:
                    state["favorites"].insert(0, q)
                save_persistence(state)
                broadcast_browsers({"type": "favorites", "data": list(state["favorites"])})
        elif typ == "clear_history":
            state["history"] = []
            save_persistence(state)
            broadcast_browsers({"type": "history", "data": []})


def handle_esp32_message(msg):
    global last_framebuffer
    typ = msg.get("type", "")
    with state_lock:
        if typ == "telemetry":
            state["connected"] = True
            state["wifi_connected"] = bool(msg.get("wifi", False))
            state["ssid"] = str(msg.get("ssid", "—"))
            state["ip"] = str(msg.get("ip", "—"))
            state["rssi"] = int(msg.get("rssi", 0) or 0)
            state["voltage"] = float(msg.get("voltage", 0.0) or 0.0)
            state["current"] = float(msg.get("current", 0.0) or 0.0)
            state["uptime"] = int(msg.get("uptime", 0) or 0)
            if msg.get("emotion") in DEFAULT_FACES:
                state["emotion"] = msg["emotion"]
            if msg.get("mode") in ("auto", "clock"):
                state["mode"] = msg["mode"]
            if "led" in msg:
                state["led"] = bool(msg["led"])

            sample = {
                "t": datetime.now().strftime("%H:%M:%S"),
                "rssi": state["rssi"],
                "voltage": round(state["voltage"], 2),
                "current": round(state["current"], 1),
            }
            state["telemetry"].append(sample)
            state["telemetry"] = state["telemetry"][-60:]

            broadcast_browsers({"type": "status", "data": status_snapshot()})
            broadcast_browsers({"type": "led", "data": state["led"]})
            broadcast_browsers({"type": "telemetry_graph", "data": list(state["telemetry"])})
        elif typ == "framebuffer":
            w = int(msg.get("w", 128))
            h = int(msg.get("h", 64))
            data = str(msg.get("data", ""))
            if w == 128 and h == 64 and len(data) == 2048:
                last_framebuffer = {"w": w, "h": h, "data": data}
                broadcast_browsers({"type": "framebuffer", "w": w, "h": h, "data": data})
        elif typ == "emotion":
            emo = str(msg.get("data", "")).strip()
            if emo in DEFAULT_FACES:
                state["emotion"] = emo
                broadcast_browsers({"type": "emotion", "data": emo})
        elif typ == "led":
            state["led"] = bool(msg.get("data", False))
            save_persistence(state)
            broadcast_browsers({"type": "led", "data": state["led"]})
        elif typ == "local_quote":
            q = str(msg.get("data", "")).strip()
            if q:
                state["buttons_pressed"] += 1
                append_history(q, "esp32-btn")
                save_persistence(state)
                broadcast_browsers({"type": "button", "data": state["buttons_pressed"]})
                broadcast_browsers({"type": "history", "data": list(state["history"])})


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/led", methods=["GET", "POST"])
def api_led():
    if request.method == "POST":
        body = request.get_json(silent=True) or {}
        led_on = bool(body.get("on", False))
        with state_lock:
            state["led"] = led_on
            save_persistence(state)
        send_to_esp32({"type": "set_led", "data": led_on})
        broadcast_browsers({"type": "led", "data": led_on})
    with state_lock:
        return jsonify({"ok": True, "led": state["led"]})


@sock.route("/ws")
def ws_endpoint(ws):
    role = "browser"
    first = ws.receive()
    if first is None:
        return
    if first == "esp32":
        role = "esp32"
        with clients_lock:
            esp32_clients.add(ws)
        with state_lock:
            state["connected"] = True
            led_state = state["led"]
        try:
            ws.send(json.dumps({"type": "set_led", "data": led_state}))
        except Exception:
            pass
        broadcast_browsers({"type": "status", "data": status_snapshot()})
    else:
        with clients_lock:
            browser_clients.add(ws)
        send_initial_browser_state(ws)
        try:
            handle_browser_message(json.loads(first))
        except Exception:
            pass

    try:
        while True:
            raw = ws.receive()
            if raw is None:
                break
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            if role == "esp32":
                handle_esp32_message(msg)
            else:
                handle_browser_message(msg)
    finally:
        with clients_lock:
            esp32_clients.discard(ws)
            browser_clients.discard(ws)
        if role == "esp32":
            with clients_lock:
                still_connected = len(esp32_clients) > 0
            with state_lock:
                state["connected"] = still_connected
            broadcast_browsers({"type": "status", "data": status_snapshot()})


_udp_started = False
_udp_lock = threading.Lock()


def ensure_udp_discovery():
    global _udp_started
    with _udp_lock:
        if not _udp_started:
            threading.Thread(target=udp_discovery_loop, daemon=True).start()
            _udp_started = True


ensure_udp_discovery()

if __name__ == "__main__":
    print(f"Quote Display server running on 0.0.0.0:{PORT}")
    app.run(host="0.0.0.0", port=PORT, threaded=True)