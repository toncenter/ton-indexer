"""Controlled receiver. Control is in-process only; public routes require HMAC."""
import base64
import collections
import hashlib
import hmac
import json
import os
import pathlib
import socket
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common import write_json


class Receiver:
    def __init__(self, root, port=0):
        self.root = pathlib.Path(root) / 'received'
        self.root.mkdir(mode=0o700, exist_ok=True)
        self.lock = threading.RLock()
        self.routes, self.records = {}, []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args):
                pass

            def handle(self):
                try:
                    super().handle()
                except (BrokenPipeError, ConnectionResetError):
                    pass  # Expected when deliberately timing out or dropping a reply.

            def reply(self, status, headers=None):
                self.send_response(status)
                self.send_header('Content-Length', '2')
                self.send_header('Cache-Control', 'no-store')
                for key, value in (headers or {}).items():
                    self.send_header(key, str(value))
                self.end_headers()
                try:
                    self.wfile.write(b'OK')
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_GET(self):
                self.reply(200 if self.path == '/healthz' else 404)

            def do_POST(self):
                size = int(self.headers.get('Content-Length', '0'))
                if not 0 < size <= 20 * 1024 * 1024:
                    self.reply(413)
                    return
                body = self.rfile.read(size)
                with owner.lock:
                    config = owner.routes.get(self.path)
                    if config is None:
                        self.reply(404)
                        return
                    wid, ts = self.headers.get('webhook-id', ''), self.headers.get('webhook-timestamp', '')
                    secret = base64.b64decode(config['secret'].removeprefix('whsec_'), validate=True)
                    signature = 'v1,' + base64.b64encode(hmac.new(secret, f'{wid}.{ts}.'.encode() + body, hashlib.sha256).digest()).decode()
                    valid = hmac.compare_digest(signature, self.headers.get('webhook-signature', ''))
                    fresh = ts.isdecimal() and abs(int(ts) - time.time()) <= 300
                    payload = json.loads(body)
                    identity = payload['data']['subscription_id'] == config['id'] and payload['data']['network'] == config['network']
                    action = dict(config['actions'].popleft()) if config['actions'] else dict(config['default'])
                    status = action.get('status', 200) if valid and fresh and identity else 401
                    token = uuid.uuid4().hex
                    fd = os.open(owner.root / (token + '.body'), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                    with os.fdopen(fd, 'wb') as f:
                        f.write(body)
                        f.flush()
                        os.fsync(f.fileno())
                    record = {'received_at': time.time(), 'webhook_id': wid, 'timestamp': ts,
                              'signature': self.headers.get('webhook-signature'), 'valid': valid and fresh and identity,
                              'body_sha256': hashlib.sha256(body).hexdigest(), 'body_file': token + '.body',
                              'status': status, 'subscription_id': config['id'], 'payload': payload}
                    write_json(owner.root / (token + '.json'), {k: v for k, v in record.items() if k != 'payload'})
                    owner.records.append(record)
                # Gate supports deterministic "request in flight" concurrency tests.
                if action.get('gate'):
                    action['gate'].wait(timeout=30)
                if action.get('delay'):
                    time.sleep(action['delay'])
                if action.get('disconnect'):
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    self.connection.close()
                    return
                self.reply(status, action.get('headers'))

        self.server = ThreadingHTTPServer(('127.0.0.1', port), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def origin(self):
        return 'http://127.0.0.1:' + str(self.server.server_port)

    def register(self, path, subscription, secret, network='testnet'):
        with self.lock:
            self.routes[path] = {'id': subscription, 'secret': secret, 'network': network,
                                 'actions': collections.deque(), 'default': {'status': 200}}

    def mode(self, path, actions=(), **default):
        with self.lock:
            self.routes[path]['actions'] = collections.deque(actions)
            self.routes[path]['default'] = default or {'status': 200}

    def secret(self, path, value):
        with self.lock:
            self.routes[path]['secret'] = value

    def deliveries(self, sid, event_type=None):
        with self.lock:
            return [r for r in self.records if r['subscription_id'] == sid and
                    (event_type is None or r['payload']['type'] == event_type)]

    def close(self):
        self.server.shutdown()
        self.server.server_close()
