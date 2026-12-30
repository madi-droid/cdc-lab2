import json
import os
import threading
import time
import urllib.request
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
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
    log.append(message)
    broadcast("chat", message)


def on_chat(peer, message):
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vector[node] = max(vector[node], count)
    vector[NODE_ID] += 1
    log.append(message)


HANDLERS = {"chat": on_chat}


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
        body = self.body()
        with lock:
            status, answer = self.post(body)
        self.reply(status, answer)

    def get(self):
        if self.path == "/health":
            return 200, {"node": NODE_ID}
        if self.path == "/log":
            return 200, {"messages": list(log)}
        return 404, {"error": "not found"}

    def post(self, body):
        if self.path == "/internal":
            receive(body["from"], body["items"])
            return 200, {}
        if self.path == "/say":
            say(body["text"])
            return 200, {"ok": True}
        return 404, {"error": "not found"}

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for p in PEERS:
        threading.Thread(target=sender, args=(p,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
