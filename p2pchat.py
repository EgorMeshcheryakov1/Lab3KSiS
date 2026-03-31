#!/usr/bin/env python3


#python p2pchat.py --ip 127.0.0.1 --name A --port 5000


import socket
import struct
import threading
import time
import sys
import argparse
import json
from datetime import datetime
from collections import OrderedDict


MSG_TEXT       = 1
MSG_NAME       = 2
MSG_CONNECT    = 3
MSG_DISCONNECT = 4
MSG_HISTORY_REQ = 5
MSG_HISTORY_RSP = 6


UDP_PORT = 45678
TCP_PORT_BASE = 5000

BROADCAST_ADDR = "255.255.255.255"
BROADCAST_INTERVAL = 5
RECV_BUFSIZE = 65536


def pack_msg(msg_type: int, data: bytes) -> bytes:
    return struct.pack("!BI", msg_type, len(data)) + data


def recv_msg(sock: socket.socket):
    header = _recvall(sock, 5)
    if not header:
        return None, None
    msg_type, length = struct.unpack("!BI", header)
    data = _recvall(sock, length) if length > 0 else b""
    return msg_type, data


def _recvall(sock: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Connection closed")
        buf += chunk
    return buf


def ts() -> str:
    return datetime.now().strftime("%H:%M:%S")


def make_event(kind: str, **kwargs) -> dict:
    return {"time": ts(), "kind": kind, **kwargs}


class P2PNode:
    def __init__(self, my_ip: str, name: str, tcp_port: int):
        self.my_ip    = my_ip
        self.name     = name
        self.tcp_port = tcp_port

        self.peers: dict = {}
        self.peers_lock = threading.Lock()

        self.history: list = []
        self.history_lock = threading.Lock()

        self._stop = threading.Event()

        self._ui_lock = threading.Lock()

    def _log(self, event: dict, print_it=True):
        with self.history_lock:
            self.history.append(event)
        if print_it:
            self._print_single_event(event)

    def _print_single_event(self, event: dict):
        kind = event["kind"]
        t = event["time"]
        if kind == "incoming":
            print(f"\r[{t}] {event['from_name']} ({event['from_ip']}): {event['text']}")
        elif kind == "outgoing":
            print(f"\r[{t}] You: {event['text']}")
        elif kind == "connected":
            print(f"\r[{t}] *** {event['peer_name']} ({event['peer_ip']}) joined ***")
        elif kind == "disconnected":
            print(f"\r[{t}] *** {event['peer_name']} ({event['peer_ip']}) left ***")
        elif kind == "info":
            print(f"\r[{t}] {event['text']}")

    def start(self):
        threading.Thread(target=self._tcp_server,   daemon=True).start()
        threading.Thread(target=self._udp_listener, daemon=True).start()
        threading.Thread(target=self._udp_broadcaster, daemon=True).start()
        self._log(make_event("info", text=f"Node started as '{self.name}' on {self.my_ip}:{self.tcp_port}"))

    def stop(self):
        self._stop.set()
        self._broadcast_disconnect()
        with self.peers_lock:
            for peer in list(self.peers.values()):
                try:
                    peer["sock"].close()
                except Exception:
                    pass
            self.peers.clear()

    def _tcp_server(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.my_ip, self.tcp_port))
        srv.listen(20)
        srv.settimeout(1.0)
        while not self._stop.is_set():
            try:
                conn, addr = srv.accept()
                threading.Thread(target=self._handle_peer, args=(conn, addr[0]), daemon=True).start()
            except socket.timeout:
                continue
            except Exception:
                break
        srv.close()

    def _handle_peer(self, sock: socket.socket, peer_ip: str):
        peer_name = peer_ip
        try:
            msg_type, data = recv_msg(sock)
            if msg_type != MSG_NAME:
                sock.close()
                return
            peer_name = data.decode("utf-8")
            self._register_peer(peer_ip, peer_name, sock)
            self._peer_loop(sock, peer_ip, peer_name)
        except Exception:
            pass
        finally:
            self._unregister_peer(peer_ip, peer_name)
            try:
                sock.close()
            except Exception:
                pass

    def _peer_loop(self, sock: socket.socket, peer_ip: str, peer_name: str):
        while not self._stop.is_set():
            msg_type, data = recv_msg(sock)
            if msg_type is None:
                break
            if msg_type == MSG_TEXT:
                text = data.decode("utf-8")
                self._log(make_event("incoming", from_name=peer_name, from_ip=peer_ip, text=text))
            elif msg_type == MSG_HISTORY_REQ:
                self._send_history(sock)
            elif msg_type == MSG_DISCONNECT:
                break

    def _register_peer(self, ip: str, name: str, sock: socket.socket):
        with self.peers_lock:
            if ip in self.peers:
                return
            self.peers[ip] = {"name": name, "sock": sock}
        self._log(make_event("connected", peer_name=name, peer_ip=ip))

    def _unregister_peer(self, ip: str, name: str):
        with self.peers_lock:
            self.peers.pop(ip, None)
        self._log(make_event("disconnected", peer_name=name, peer_ip=ip))

    def _udp_broadcaster(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.my_ip, 0))
        payload = json.dumps({"name": self.name, "tcp_port": self.tcp_port}).encode("utf-8")
        while not self._stop.is_set():
            try:
                sock.sendto(payload, (BROADCAST_ADDR, UDP_PORT))
            except Exception:
                pass
            self._stop.wait(BROADCAST_INTERVAL)
        sock.close()

    def _udp_listener(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.bind(("", UDP_PORT))
        sock.settimeout(1.0)
        while not self._stop.is_set():
            try:
                data, addr = sock.recvfrom(1024)
                peer_ip = addr[0]
                if peer_ip == self.my_ip:
                    continue
                info = json.loads(data.decode("utf-8"))
                peer_name = info.get("name", peer_ip)
                peer_port = info.get("tcp_port", TCP_PORT_BASE)
                with self.peers_lock:
                    already = peer_ip in self.peers
                if not already:
                    threading.Thread(
                        target=self._connect_to_peer,
                        args=(peer_ip, peer_port, peer_name),
                        daemon=True
                    ).start()
            except socket.timeout:
                continue
            except Exception:
                continue
        sock.close()

    def _connect_to_peer(self, peer_ip: str, peer_port: int, hint_name: str):
        with self.peers_lock:
            if peer_ip in self.peers:
                return
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind((self.my_ip, 0))
            sock.settimeout(5.0)
            sock.connect((peer_ip, peer_port))
            sock.settimeout(None)
            sock.sendall(pack_msg(MSG_NAME, self.name.encode("utf-8")))
            self._register_peer(peer_ip, hint_name, sock)
            self._peer_loop(sock, peer_ip, hint_name)
        except Exception:
            pass
        finally:
            with self.peers_lock:
                entry = self.peers.get(peer_ip)
            if entry:
                self._unregister_peer(peer_ip, entry["name"])

    def _broadcast_disconnect(self):
        with self.peers_lock:
            peers = list(self.peers.values())
        for peer in peers:
            try:
                peer["sock"].sendall(pack_msg(MSG_DISCONNECT, b""))
            except Exception:
                pass

    def _send_history(self, sock: socket.socket):
        with self.history_lock:
            data = json.dumps(self.history).encode("utf-8")
        try:
            sock.sendall(pack_msg(MSG_HISTORY_RSP, data))
        except Exception:
            pass

    def _receive_history(self, sock: socket.socket):
        try:
            msg_type, data = recv_msg(sock)
            if msg_type == MSG_HISTORY_RSP:
                events = json.loads(data.decode("utf-8"))
                with self.ui_lock:
                    print("\r--- History from peer ---")
                for ev in events:
                    self._print_event(ev)
                with self.ui_lock:
                    print("\r--- End of history ---")
                    sys.stdout.write("> ")
                    sys.stdout.flush()
        except Exception:
            pass

    def send_message(self, text: str):
        payload = pack_msg(MSG_TEXT, text.encode("utf-8"))
        with self.peers_lock:
            peers = list(self.peers.values())
        failed = []
        for peer in peers:
            try:
                peer["sock"].sendall(payload)
            except Exception:
                failed.append(peer)
        self._log(make_event("outgoing", text=text))

    def show_peers(self):
        with self.peers_lock:
            peers = dict(self.peers)
        with self._ui_lock:
            if not peers:
                print("\rNo peers connected.")
            else:
                print(f"\rConnected peers ({len(peers)}):")
                for ip, info in peers.items():
                    print(f"  {info['name']} @ {ip}")
            sys.stdout.write("> ")
            sys.stdout.flush()

    def show_history(self):
        with self.history_lock:
            events = list(self.history)
        with self._ui_lock:
            print("\r--- Full history ---")
            for ev in events:
                self._print_single_event(ev)
            print("\r--- End ---")
            sys.stdout.write("> ")
            sys.stdout.flush()


def parse_args():
    parser = argparse.ArgumentParser(description="P2P Chat")
    parser.add_argument("--ip",   required=True, help="Local IP to bind (e.g. 127.0.0.1)")
    parser.add_argument("--name", required=True, help="Your display name")
    parser.add_argument("--port", type=int, default=TCP_PORT_BASE, help="TCP listen port (default 5000)")
    return parser.parse_args()


def main():
    args = parse_args()
    node = P2PNode(my_ip=args.ip, name=args.name, tcp_port=args.port)
    node.start()

    print(f"P2P Chat started. You are '{args.name}' on {args.ip}:{args.port}")
    print("Commands:  /peers  /history  /quit  — or just type a message and press Enter")
    print()

    try:
        while True:
            sys.stdout.write("> ")
            sys.stdout.flush()
            try:
                line = input().strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not line:
                continue
            if line == "/quit":
                break
            elif line == "/peers":
                node.show_peers()
            elif line == "/history":
                node.show_history()
            else:
                node.send_message(line)
    finally:
        node.stop()
        print("\nBye!")


if __name__ == "__main__":
    main()