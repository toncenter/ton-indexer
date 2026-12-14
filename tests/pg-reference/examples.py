"""Capture unmodified API examples and the exact requests used to fetch them."""
import json
import sys
import time
import urllib.request
from pathlib import Path

out, port, height = sys.argv[1:]
base = f"http://127.0.0.1:{port}/api/v3/"
for attempt in range(100):
    try:
        with urllib.request.urlopen(base + "masterchainInfo", timeout=5):
            break
    except OSError:
        if attempt == 99:
            raise
        time.sleep(0.2)

requests = [
    "masterchainInfo",
    f"transactionsByMasterchainBlock?seqno={height}&limit=10",
    "messages?limit=10",
    f"traces?mc_seqno={height}&limit=10",
    f"actions?mc_seqno={height}&limit=10",
]
Path(out, "requests").write_text("\n".join(requests) + "\n")
for path in requests:
    with urllib.request.urlopen(base + path, timeout=15) as response:
        data = response.read()
        assert json.loads(data)
        Path(out, path.split("?")[0] + ".json").write_bytes(data)
