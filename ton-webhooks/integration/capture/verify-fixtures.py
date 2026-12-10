#!/usr/bin/env python3
"""Verify captured links, BOC hashes and edge cases; this is not a receipt verifier."""
import argparse
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--decoder", required=True, help="absolute path to compiled decode-bodies.go")
    args = parser.parse_args()
    root = Path(__file__).parent.parent / "testdata"
    cases = json.loads((root / "cases.json").read_text())
    payloads = json.loads((root / "payloads.json").read_text())

    def key(table, value):
        return f"ton-index:v1:{table}:{value}:payload"

    def require(condition, context):
        if not condition:
            raise RuntimeError(context)

    newer_wallets = 0
    for name, fixture in cases.items():
        c = fixture["row"]
        i, o, r, s, j = (c[n] for n in ["incoming", "outgoing", "receiver", "sender", "transfer"])
        require(i["msg_hash"] == o["msg_hash"] and i["body_hash"] == o["body_hash"], name + ": message link")
        for m, tx in [(i, r), (o, s)]:
            require((m["tx_hash"], m["tx_lt"], m["mc_seqno"]) ==
                    (tx["hash"], tx["lt"], tx["mc_block_seqno"]), name + ": transaction link")
        require(i["source"] == s["account"] and i["destination"] == r["account"], name + ": endpoints")
        if j:
            require((j["tx_hash"], j["tx_lt"], j["mc_seqno"]) ==
                    (s["hash"], s["lt"], s["mc_block_seqno"]), name + ": transfer link")
            require(fixture.get("ownership_resolution") == "latest_jetton_wallets_assumption",
                    name + ": ownership basis")
            wallet = fixture["observed_latest_wallets"].get(key("jetton_wallets", r["account"]))
            require(wallet is not None, name + ": missing current receiver wallet")
            require(wallet["address"].upper() == r["account"].upper(), name + ": wallet address")
            require(wallet["owner"].upper() == j["destination"].upper(), name + ": current owner")
            require(wallet["jetton"].upper() == j["jetton_master_address"].upper(), name + ": current master")
            # A newer record is intentionally accepted for ownership in v1.
            newer_wallets += int(wallet["last_transaction_lt"]) > r["lt"]
        if fixture["expected"] == "eligible_under_classifier_pattern":
            require(j is not None, name + ": eligible candidate needs a raw transfer")
            require(not s["aborted"] and not r["aborted"] and r["compute_success"] is True
                    and r["action_success"] is not False, name + ": receiver phases")
        require(all(k in payloads for k in fixture["payload_keys"]), name + ": payload manifest")
        if fixture["message_lists_complete"]:
            require(not fixture["uncaptured_payload_keys"], name + ": incomplete capture")
            for side in ["receiver", "sender"]:
                messages = c[side + "_messages"]
                require(sum(m["direction"] == "in" for m in messages) == 1, name + ": incoming count")
                phase_count = c[side]["action_msgs_created"]
                if phase_count is not None and not c[side]["aborted"]:
                    require(sum(m["direction"] == "out" for m in messages) == phase_count, name + ": outgoing count")
                for message in messages:
                    for field in ["body_hash", "init_state_hash"]:
                        if message[field]:
                            require(payloads.get(key("message_contents", message[field])) is not None,
                                    name + ": missing required content")

    for filename, flags in [("decoded-bodies.json", []), ("decoded-init.json", ["-state-init"])]:
        expected = json.loads((root / filename).read_text())
        result = subprocess.run([args.decoder] + flags, check=True, capture_output=True,
                                input=json.dumps({k: payloads[k] for k in expected}).encode())
        actual = json.loads(result.stdout)
        require(actual == expected, filename + ": decoded values differ")
        require(all(v.get("hash_matches") for v in actual.values()), filename + ": BOC hash mismatch")

    require(newer_wallets > 0, "fixtures must cover a current wallet newer than the transfer")
    body = json.loads((root / "decoded-bodies.json").read_text())
    init = json.loads((root / "decoded-init.json").read_text())
    # Retain StateInit observations as diagnostics, not the v1 ownership proof.
    for name in ["jetton_wallet_v1", "jetton_wallet_v2", "jetton_wallet_governed"]:
        c = cases[name]["row"]
        d = init[key("message_contents", c["incoming"]["init_state_hash"])]
        require(d["address_hash"] == c["receiver"]["account"].split(":")[1], name + ": StateInit address")
        require(d["owner"].upper() == c["transfer"]["destination"].upper(), name + ": initial owner")
        require(d["master"].upper() == c["transfer"]["jetton_master_address"].upper(), name + ": initial master")
    c = cases["no_notification"]["row"]
    require(body[key("message_contents", c["incoming"]["body_hash"])]["forward_ton_amount"] == "0",
            "no_notification: forward amount")
    require(not any(m["direction"] == "out" and m["opcode"] == 0x7362D09C for m in c["receiver_messages"]),
            "no_notification: unexpected notification")
    c = cases["receiver_failed_bounced"]["row"]
    require(not c["sender"]["aborted"] and c["receiver"]["aborted"] and c["receiver"]["compute_success"] is False,
            "failed receiver phases")
    require(any(m["direction"] == "out" and m["bounced"] for m in c["receiver_messages"]), "missing bounce")
    c = cases["cross_block"]["row"]
    require(c["receiver"]["mc_block_seqno"] == c["sender"]["mc_block_seqno"] + 1, "real N+1")
    for name in ["amount_difference_1", "amount_difference_2"]:
        c = cases[name]["row"]
        require(int(body[key("message_contents", c["incoming"]["body_hash"])]["amount"]) != c["transfer"]["amount"],
                name + ": expected different amounts")
    for name in ["mint_candidate", "unrecognized_forward", "nonstandard_unrecognized"]:
        require(cases[name]["row"]["transfer"] is None, name + ": unexpected raw transfer")
    first, second = (cases["intermediate_" + s]["row"]["receiver"] for s in ["first", "second"])
    require((first["account"], first["mc_block_seqno"]) == (second["account"], second["mc_block_seqno"]),
            "intermediate state: account/block")
    require(first["lt"] < second["lt"] and first["account_state_hash_after"] == second["account_state_hash_before"],
            "intermediate state: link")
    state_key = key("account_states", first["account_state_hash_after"])
    require(state_key in payloads and payloads[state_key] is None, "expected absent intermediate state")
    print(f"OK: {len(cases)} captured cases; links, content hashes and edge-case evidence verified. "
          f"Ownership matches current wallets under the v1 assumption ({newer_wallets} newer records). "
          "The webhook reader, scheduling and PG-only behavior remain separate checks.")


if __name__ == "__main__":
    main()
