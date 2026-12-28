import queue
import copy
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import error, request

NODE_ID = os.environ.get("NODE_ID", "node-a")
PEERS_RAW = os.environ.get("PEERS", "")


def parse_peers(raw: str) -> list[str]:
    peers = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        url = item if item.startswith("http") else f"http://{item}"
        url = url.rstrip("/")
        if url not in peers:
            peers.append(url)
    return peers


PEERS = parse_peers(PEERS_RAW)

def peer_url_for(node_id: str) -> str | None:
    for peer in PEERS:
        hostname = peer.split("//")[-1].split(":")[0]
        if hostname == node_id:
            return peer
    return None


LOCK = threading.Lock()
lamport_clock = 0
vc_clock = {}
messages: list[dict] = []
seen_ids: set[str] = set()
pending: list[dict] = []
kv_store: dict[str, list[dict]] = {}
balance = 1000
transfer_seen: set[str] = set()
snapshots: dict[str, dict] = {}

outbound_queues = {peer: queue.Queue() for peer in PEERS}



def clock_after(a: dict, b: dict) -> bool:
    keys = set(a) | set(b)
    return (
        all(a.get(k, 0) >= b.get(k, 0) for k in keys)
        and any(a.get(k, 0) > b.get(k, 0) for k in keys)

    )

def merge_version(key: str, incoming: dict) -> None:
    with LOCK:
        versions = kv_store.setdefault(key, [])
        for old in versions:
            if old["vc"] == incoming["vc"] and old["value"] == incoming["value"]:
                return
        if any(clock_after(old["vc"], incoming["vc"]) for old in versions):
            return
        versions[:] = [old for old in versions if not clock_after(incoming["vc"], old["vc"])]
        versions.append(copy.deepcopy(incoming))


def send_with_retry(peer_url: str, payload: dict) -> None:
    data = json.dumps(payload).encode("utf-8")
    target = f"{peer_url}/internal/chat"
    delay = 0.2
    while True:
        req = request.Request(
            target,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with request.urlopen(req, timeout=1.0) as resp:
                if 200 <= resp.status < 300:
                    return
        except (error.URLError, TimeoutError, OSError):
            pass
        time.sleep(delay)
        delay = min(delay * 1.5, 2.0)





def send_kv_version(peer_url: str, key: str, version: dict) -> None:
    payload = {"key": key, "version": version}
    data = json.dumps(payload).encode("utf-8")
    target = f"{peer_url}/internal/kv"
    delay = 0.2
    while True:
        req = request.Request(
            target,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with request.urlopen(req, timeout=1.0) as resp:
                if 200 <= resp.status < 300:
                    return
        except (error.URLError, TimeoutError, OSError):
            pass
        time.sleep(delay)
        delay = min(delay * 1.5, 2.0)


def enqueue_outbound(peer_url: str, path: str, payload: dict) -> None:
    outbound_queues[peer_url].put((path, copy.deepcopy(payload)))


def outbound_worker(peer_url: str) -> None:
    while True:
        path, payload = outbound_queues[peer_url].get()
        data = json.dumps(payload).encode("utf-8")
        target = f"{peer_url}{path}"
        delay = 0.2

        while True:
            req = request.Request(
                target,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                with request.urlopen(req, timeout=1.0) as resp:
                    if 200 <= resp.status < 300:
                        break
            except (error.URLError, TimeoutError, OSError):
                pass

            time.sleep(delay)
            delay = min(delay * 1.5, 2.0)

        outbound_queues[peer_url].task_done()


def start_outbound_workers() -> None:
    for peer in PEERS:
        threading.Thread(
            target=outbound_worker,
            args=(peer,),
            daemon=True,
        ).start()


def broadcast_kv_version(key: str, version: dict) -> None:
    for peer in PEERS:
        threading.Thread(
            target=send_kv_version,
            args=(peer, key, version),
            daemon=True,
        ).start()



def broadcast_message(payload: dict) -> None:
    for peer in PEERS:


        if peer.endswith(":8000") and NODE_ID in peer:
            continue
        threading.Thread(target=send_with_retry, args=(peer, payload), daemon=True).start()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        return

    def _send_json(self, code: int, body: dict) -> None:
        raw = json.dumps(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self):
        if self.path == "/balance":
            with LOCK:
                current_balance = balance
            self._send_json(200, {"balance": current_balance})
            return

        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path[len("/snapshot/"):]
            with LOCK:
                snap = snapshots.get(snapshot_id)
                if snap is None:
                    self._send_json(404, {"error": "snapshot not found"})
                    return

                result = {
                    "done": snap["done"],
                    "balance": snap["balance"],
                    "in_flight": copy.deepcopy(snap["in_flight"]),
                }

            self._send_json(200, result)
            return

        if self.path == "/health":
            self._send_json(200, {"status": "ok", "node": NODE_ID})

            return
        

        if self.path == "/log":
            with LOCK:
                out = [
                    {
                        "text": m["text"],
                        "from": m["from"],
                        "lamport": m["lamport"],
                        "vc": copy.deepcopy(m.get("vc", {})),
                    }
                    for m in messages
                ]
            self._send_json(200, {"messages": out})
            return

        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]
            with LOCK:
                versions = copy.deepcopy(kv_store.get(key, []))
            self._send_json(200, {"versions": versions})
            return

        self._send_json(404, {"error": "not found"})

    def do_POST(self):
        global lamport_clock, balance

        if self.path == "/say":
            body = self._read_json()
            text = body.get("text", "")
            msg_id = str(uuid.uuid4())

            with LOCK:

                seen_counts = {}
                for m in messages:
    
                    sender = m.get("from",  "")
                    seen_counts[sender] = seen_counts.get(sender, 0) + 1

                lamport_clock += 1
                vc_clock[NODE_ID] = vc_clock.get(NODE_ID, 0) + 1
                entry = {
                    "id": msg_id,
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": copy.deepcopy(vc_clock),
                    "seen": copy.deepcopy(seen_counts),
                }
                messages.append(entry)
                seen_ids.add(msg_id)
                payload = dict(entry)

            self._send_json(200, {"status": "queued", "lamport": payload["lamport"]})
            broadcast_message(payload)
            return

        if self.path == "/internal/chat":
            msg = self._read_json()
            msg_id = msg.get("id")
            received_clock = int(msg.get("lamport", 0))
            received_vc = msg.get("vc") or {}
            received_seen = msg.get("seen") or {}

            incoming = {
                "id": msg_id or str(uuid.uuid4()),
                "text": msg.get("text", ""),
                "from": msg.get("from", ""),
                "lamport": received_clock,
                "vc": {k: int(v) for k, v in received_vc.items()},
                "seen": {k: int(v) for k, v in received_seen.items()},
            }

            with LOCK:
                pending_ids = {m["id"] for m in pending}

                if incoming["id"] in seen_ids or incoming["id"] in pending_ids:
                    self._send_json(200, {"status": "duplicate"})
                    return

                pending.append(incoming)

                progress = True
                while progress:
                    progress = False

                    counts = {}
                    for m in messages:
                        sender = m.get("from", "")
                        counts[sender] = counts.get(sender, 0) + 1

                    for waiting in pending:
                        ready = all(
                            counts.get(sender, 0) >= required
                            for sender, required in waiting["seen"].items()
                        )

                        if ready:
                            lamport_clock = max(
                                lamport_clock, waiting["lamport"]
                            ) + 1

                            for k, v in waiting["vc"].items():
                                vc_clock[k] = max(vc_clock.get(k, 0), v)

                            vc_clock[NODE_ID] = vc_clock.get(NODE_ID, 0) + 1

                            messages.append(waiting)
                            seen_ids.add(waiting["id"])
                            pending.remove(waiting)
                            progress = True
                            break

        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())
            peer_ids = {
                peer.split("//")[-1].split(":")[0]
                for peer in PEERS
            }

            marker_payload = {
                "id": snapshot_id,
                "from": NODE_ID,
            }

            with LOCK:
                snapshots[snapshot_id] = {
                    "done": not peer_ids,
                    "balance": balance,
                    "in_flight": {peer_id: [] for peer_id in peer_ids},
                    "recording": set(peer_ids),
                    "received_markers": set(),
                }

                for peer in PEERS:
                    enqueue_outbound(
                        peer, "/internal/snapshot", marker_payload
                    )

            self._send_json(200, {"id": snapshot_id})
            return

        if self.path == "/transfer":
            body = self._read_json()
            destination = body.get("to")
            amount = body.get("amount")

            if (
                not isinstance(destination, str)
                or not isinstance(amount, int)
                or isinstance(amount, bool)
                or amount <= 0
            ):
                self._send_json(400, {"error": "invalid transfer"})
                return

            peer_url = peer_url_for(destination)
            if peer_url is None:
                self._send_json(400, {"error": "unknown destination"})
                return

            with LOCK:
                if balance < amount:
                    self._send_json(400, {"error": "insufficient balance"})
                    return

                balance -= amount
                payload = {
                    "id": str(uuid.uuid4()),
                    "from": NODE_ID,
                    "amount": amount,
                }
                enqueue_outbound(
                    peer_url, "/internal/transfer", payload
                )

            self._send_json(200, {"status": "sent", "id": payload["id"]})
            return

        if self.path == "/internal/transfer":
            msg = self._read_json()
            transfer_id = msg.get("id")
            sender = msg.get("from")
            amount = msg.get("amount")

            if (
                not isinstance(transfer_id, str)
                or not isinstance(sender, str)
                or not isinstance(amount, int)
                or isinstance(amount, bool)
                or amount <= 0
            ):
                self._send_json(400, {"error": "invalid transfer"})
                return

            with LOCK:
                if transfer_id in transfer_seen:
                    self._send_json(200, {"status": "duplicate"})
                    return

                transfer_seen.add(transfer_id)
                balance += amount

                for snap in snapshots.values():
                    if not snap.get("done", False):
                        if sender in snap.get("recording", set()):
                            snap["in_flight"].setdefault(sender, []).append(amount)

            self._send_json(200, {"status": "received"})
            return

        if self.path == "/internal/snapshot":
            msg = self._read_json()
            snapshot_id = msg.get("id")
            sender = msg.get("from")

            if not isinstance(snapshot_id, str) or not isinstance(sender, str):
                self._send_json(400, {"error": "invalid marker"})
                return

            peer_ids = {
                peer.split("//")[-1].split(":")[0]
                for peer in PEERS
            }

            marker_payload = {
                "id": snapshot_id,
                "from": NODE_ID,
            }
            with LOCK:
                snap = snapshots.get(snapshot_id)

                if snap is None:
                    snap = {
                        "done": False,
                        "balance": balance,
                        "in_flight": {peer_id: [] for peer_id in peer_ids},
                        "recording": peer_ids - {sender},
                        "received_markers": {sender},
                    }
                    snapshots[snapshot_id] = snap

                    for peer in PEERS:
                        enqueue_outbound(
                            peer, "/internal/snapshot", marker_payload
                        )
                else:
                    snap["received_markers"].add(sender)
                    snap["recording"].discard(sender)

                snap["done"] = peer_ids.issubset(
                    snap["received_markers"]
                )

            self._send_json(200, {"status": "marker received"})
            return

        if self.path == "/internal/kv":
            msg = self._read_json()
            key = msg.get("key")
            version = msg.get("version")
            if not isinstance(key, str) or not isinstance(version, dict):
                self._send_json(400, {"error": "invalid payload"})
                return
            merge_version(key, version)
            self._send_json(200, {"status": "ok"})
            return

            self._send_json(200, {"status": "ok"})
            return
        self._send_json(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]
            body = self._read_json()
            context = body.get("context") or {}
            with LOCK:
                versions = kv_store.setdefault(key, [])
                own_max = max((int(v.get("vc", {}).get(NODE_ID, 0)) for v in versions), default=0)
                new_vc = {k: int(v) for k, v in context.items()}
                new_vc[NODE_ID] = max(int(new_vc.get(NODE_ID, 0)), own_max) + 1
                version = {"value": body.get("value"), "vc": new_vc}
                if not any(clock_after(old["vc"], new_vc) for old in versions):
                    versions[:] = [old for old in versions if not clock_after(new_vc, old["vc"])]
                    versions.append(copy.deepcopy(version))
            self._send_json(200, {"status": "ok"})
            broadcast_kv_version(key, version)
            return



def main():
    start_outbound_workers()
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    print(f"[{NODE_ID}] listening on 0.0.0.0:8000 peers={PEERS}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()

