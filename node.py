import json
import os
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}

lock = threading.Condition()

outbox = {p: [] for p in PEERS}
sent = {p: 0 for p in PEERS}
received = {p: 0 for p in PEERS}

lamport = 0
vector = {n: 0 for n in [NODE_ID, *PEERS]}
log = []
shown = {n: 0 for n in vector}
waiting = []

store = {}
writes = {}

balance = 1000
snapshots = {}


def send(peer, kind, data):
    sent[peer] += 1
    outbox[peer].append({"seq": sent[peer], "kind": kind, "data": data})
    lock.notify_all()


def broadcast(kind, data):
    for peer in PEERS:
        send(peer, kind, data)


def sender(peer):
    url = f"http://{PEERS[peer]}/internal"
    while True:
        with lock:
            while not outbox[peer]:
                lock.wait()
            batch = outbox[peer][:50]
            body = json.dumps({"from": NODE_ID, "items": batch}).encode()
        try:
            urllib.request.urlopen(urllib.request.Request(url, body), timeout=1).close()
        except Exception:
            time.sleep(0.2)
            continue
        with lock:
            del outbox[peer][:len(batch)]


def receive(peer, items):
    for item in items:
        # a repeated batch may contain items we already have
        if item["seq"] <= received[peer]:
            continue
        received[peer] = item["seq"]
        HANDLERS[item["kind"]](peer, item["data"])


def say(text):
    global lamport
    lamport += 1
    vector[NODE_ID] += 1
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector), "seen": dict(shown)}
    log.append(message)
    shown[NODE_ID] += 1
    broadcast("chat", message)


def on_chat(peer, message):
    waiting.append(message)
    while True:
        ready = next((m for m in waiting if can_show(m)), None)
        if ready is None:
            return
        waiting.remove(ready)
        show(ready)


def can_show(message):
    return all(shown[node] >= count for node, count in message["seen"].items())


def show(message):
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vector[node] = max(vector[node], count)
    vector[NODE_ID] += 1
    log.append(message)
    shown[message["from"]] += 1


def covers(x, y):
    return all(x.get(node, 0) >= count for node, count in y.items())


def put(key, value, context):
    # the counter must grow even if the client sends an old context
    writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
    version = {"value": value, "vc": {**context, NODE_ID: writes[key]}}
    add_version(key, version)
    broadcast("write", {"key": key, "version": version})


def add_version(key, new):
    versions = store.setdefault(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def on_write(peer, data):
    add_version(data["key"], data["version"])


def transfer(peer, amount):
    global balance
    balance -= amount
    send(peer, "money", amount)


def on_money(peer, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if peer in snapshot["open"]:
            snapshot["in_flight"][peer].append(amount)


def start_snapshot(sid):
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast("marker", sid)


def on_marker(peer, sid):
    if sid not in snapshots:
        start_snapshot(sid)
    # everything sent before the marker has already arrived on this channel
    snapshots[sid]["open"].discard(peer)


HANDLERS = {"chat": on_chat, "write": on_write, "money": on_money, "marker": on_marker}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        with lock:
            status, answer = self.get()
        self.reply(status, answer)

    def do_POST(self):
        self.change(self.post)

    def do_PUT(self):
        self.change(self.put)

    def change(self, action):
        try:
            body = self.body()
            with lock:
                status, answer = action(body)
        except (KeyError, TypeError, ValueError, AttributeError):
            status, answer = 400, {"error": "bad request"}
        self.reply(status, answer)

    def get(self):
        if self.path == "/health":
            return 200, {"node": NODE_ID}
        if self.path == "/log":
            return 200, {"messages": list(log)}
        if self.path.startswith("/kv/"):
            return 200, {"versions": store.get(self.path.removeprefix("/kv/"), [])}
        if self.path == "/balance":
            return 200, {"balance": balance}
        if self.path.startswith("/snapshot/"):
            snapshot = snapshots.get(self.path.removeprefix("/snapshot/"))
            if snapshot:
                return 200, {"done": not snapshot["open"], "balance": snapshot["balance"],
                             "in_flight": {p: list(x) for p, x in snapshot["in_flight"].items()}}
        return 404, {"error": "not found"}

    def post(self, body):
        if self.path == "/internal":
            receive(body["from"], body["items"])
            return 200, {}
        if self.path == "/say":
            say(body["text"])
            return 200, {"ok": True}
        if self.path == "/transfer":
            if body["to"] not in PEERS or not 0 < body["amount"] <= balance:
                return 400, {"error": "bad transfer"}
            transfer(body["to"], body["amount"])
            return 200, {"ok": True}
        if self.path == "/snapshot":
            sid = uuid.uuid4().hex
            start_snapshot(sid)
            return 200, {"id": sid}
        return 404, {"error": "not found"}

    def put(self, body):
        if not self.path.startswith("/kv/"):
            return 404, {"error": "not found"}
        put(self.path.removeprefix("/kv/"), body["value"], body.get("context") or {})
        return 200, {"ok": True}

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for p in PEERS:
        threading.Thread(target=sender, args=(p,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
