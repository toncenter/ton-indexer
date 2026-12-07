#!/usr/bin/env python3
"""Read-only fixture capture via psql/redis-cli. Credentials come from their normal env."""
import argparse
import json
import os
from pathlib import Path
import subprocess


def run(args, env, timeout=45):
    result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "source command failed")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for raw diagnostic data")
    parser.add_argument("--redis-host", default="127.0.0.1")
    parser.add_argument("--redis-port", type=int, default=16666)
    parser.add_argument("--window-blocks", type=int, default=1000)
    parser.add_argument("--candidate-limit", type=int, default=1500)
    args = parser.parse_args()
    if not 1 <= args.window_blocks <= 10000 or not 1 <= args.candidate_limit <= 5000:
        parser.error("window must be 1..10000 blocks; candidate limit must be 1..5000")
    args.output.mkdir(parents=True, exist_ok=False)
    env = os.environ.copy()
    env["PGAPPNAME"] = "ton-webhooks-capture-readonly"
    env["PGCONNECT_TIMEOUT"] = "10"
    env["PGOPTIONS"] = env.get("PGOPTIONS", "") + " -c default_transaction_read_only=on"
    redis = ["redis-cli", "-h", args.redis_host, "-p", str(args.redis_port), "--json"]
    watermark_key = "ton-index:v1:progress:finalized_mc_seqno"

    def kv(*command):
        return json.loads(run(redis + list(command), env, timeout=15))

    watermark = int(kv("GET", watermark_key))  # Missing/non-numeric means not ready.
    if watermark < 0:
        raise RuntimeError("invalid Kvrocks watermark")
    capture = json.loads(run([
        "psql", "-X", "-q", "-t", "-A", "-v", "ON_ERROR_STOP=1",
        "-v", f"kv_head={watermark}", "-v", f"window_blocks={args.window_blocks}",
        "-v", f"candidate_limit={args.candidate_limit}",
        "-f", str(Path(__file__).with_suffix(".sql")),
    ], env))
    if capture["bounds"] is None:
        raise RuntimeError("progress/split row missing; this probe expects the split-enabled test stand")
    (args.output / "capture.json").write_text(json.dumps(capture, indent=2) + "\n")

    keys = set()
    for candidate in capture["candidates"]:
        for tx in (candidate["receiver"], candidate["sender"]):
            if tx:
                keys.add(f"ton-index:v1:jetton_wallets:{tx['account']}:payload")
                for field in ("account_state_hash_before", "account_state_hash_after"):
                    if tx[field]:
                        keys.add(f"ton-index:v1:account_states:{tx[field]}:payload")
        for message in (candidate["receiver_messages"] or []) + (candidate["sender_messages"] or []):
            for field in ("body_hash", "init_state_hash"):
                if message[field]:
                    keys.add(f"ton-index:v1:message_contents:{message[field]}:payload")
    keys = sorted(keys)
    payloads = {}
    for start in range(0, len(keys), 500):
        batch = keys[start:start + 500]
        values = kv("MGET", *batch)
        if not isinstance(values, list) or len(values) != len(batch):
            raise RuntimeError("invalid MGET response")
        payloads.update((key, json.loads(value) if value is not None else None)
                        for key, value in zip(batch, values))
    final_watermark = int(kv("GET", watermark_key))
    if final_watermark < capture["bounds"]["head"]:
        raise RuntimeError("Kvrocks watermark rolled back during capture; discard this capture")
    (args.output / "payloads.json").write_text(json.dumps(payloads, indent=2) + "\n")
    summary = {
        "bounds": capture["bounds"], "kv_watermark_after": final_watermark,
        "candidates": len(capture["candidates"]), "payloads": len(payloads),
        "missing_by_table": {},
        "note": "Diagnostic evidence, not verified webhook events; missing values are preserved.",
    }
    for key, value in payloads.items():
        if value is None:
            table = key.split(":")[2]
            summary["missing_by_table"][table] = summary["missing_by_table"].get(table, 0) + 1
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
