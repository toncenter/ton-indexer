"""HTTP, deadlines and evidence shared by the live and isolated e2e suites."""
import contextlib
import json
import os
import pathlib
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

if not __debug__:
    raise RuntimeError("e2e requires Python assertions; disable -O/PYTHONOPTIMIZE")


def write_json(path, value):
    path = pathlib.Path(path)
    tmp = path.with_name(path.name + '.tmp')
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, 'w') as f:
        json.dump(value, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)


def eventually(predicate, label, timeout=120, interval=1):
    deadline = time.monotonic() + timeout
    while True:
        value = predicate()
        if value:
            return value
        if time.monotonic() >= deadline:
            raise AssertionError('Deadline exceeded: ' + label)
        time.sleep(interval)


class HTTP:
    def __init__(self, base, key=None, headers=None, pace=0):
        self.base, self.key, self.headers, self.pace = base.rstrip('/'), key, headers or {}, pace
        self.last = 0
        self.lock = threading.Lock()

    def call(self, method, path, body=None, headers=None, key=None):
        h = {'Content-Type': 'application/json', 'Accept': 'application/json',
             'User-Agent': 'ton-webhooks-e2e/1', **self.headers, **(headers or {})}
        if self.key:
            h['X-API-Key'] = self.key
        if method == 'POST':
            h.setdefault('Idempotency-Key', key or str(uuid.uuid4()))
        raw = json.dumps(body).encode() if body is not None else None
        for attempt in range(5):
            with self.lock:
                time.sleep(max(0, self.pace - (time.monotonic() - self.last)))
                self.last = time.monotonic()
            req = urllib.request.Request(self.base + path, data=raw, method=method, headers=h)
            try:
                with urllib.request.urlopen(req, timeout=35) as response:
                    status, content, rh = response.status, response.read(), response.headers
            except urllib.error.HTTPError as response:
                status, content, rh = response.code, response.read(), response.headers
            # Gateway throttling can be retried with the SAME idempotency key.
            if status == 429 and attempt < 4:
                time.sleep(2.5)
                continue
            value = json.loads(content) if content and rh.get_content_type() == 'application/json' else None
            return status, value, dict(rh.items())

    def expect(self, status, method, path, body=None, **kwargs):
        actual, value, headers = self.call(method, path, body, **kwargs)
        error = value.get('error') if isinstance(value, dict) else None
        # Never dump request headers, credential values or complete responses (create includes a secret).
        assert actual == status, f'{method} {path.split("?")[0]}: HTTP {actual}, expected {status}; error={error}'
        return value

    def query(self, path, **params):
        return self.expect(200, 'GET', path + '?' + urllib.parse.urlencode(params, doseq=True))


class Evidence:
    def __init__(self, root, suite):
        self.root = pathlib.Path(root)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.path = self.root / (suite + '-report.json')
        if self.path.exists():
            previous = json.loads(self.path.read_text())
            history = self.root / 'history'
            history.mkdir(mode=0o700, exist_ok=True)
            write_json(history / (suite+'-'+previous['run_id']+'.json'), previous)
        self.data = {'suite': suite, 'run_id': uuid.uuid4().hex, 'started_at': time.time(), 'scenarios': []}
        self.save()

    def save(self):
        write_json(self.path, self.data)

    @contextlib.contextmanager
    def scenario(self, name):
        row = {'name': name, 'started_at': time.time(), 'status': 'running'}
        self.data['scenarios'].append(row)
        self.save()
        print('START ' + name, flush=True)
        try:
            yield row
        except BaseException as error:
            row.update(status='failed', error=str(error), finished_at=time.time())
            self.save()
            print('FAIL ' + name + ': ' + str(error), flush=True)
            raise
        else:
            row.update(status='passed', finished_at=time.time())
            self.save()
            print('PASS ' + name, flush=True)


def normalize_address(value):
    if ':' in value:
        return value.lower()
    import base64
    b = base64.urlsafe_b64decode(value + '=' * (-len(value) % 4))
    assert len(b) == 36, 'invalid friendly address'
    return str(int.from_bytes(b[1:2], 'big', signed=True)) + ':' + b[2:34].hex()
