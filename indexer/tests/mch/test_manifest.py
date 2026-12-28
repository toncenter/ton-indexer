from pathlib import Path

import pytest
import yaml

from indexer.events.mch import ir_emit
from indexer.events.mch.diagnostics import CompileError, R042_MANIFEST_ORDER


def _matcher(name):
    return f"matcher {name} {{ produces result\n op 1 @x\n out {{ v: 1 }} }}\n"


@pytest.mark.parametrize("order, message", [
    ([], "'m' is missing"),
    (["m", "m"], "'m' is listed twice"),
    (["m", "unknown"], "'unknown' has no matcher"),
    ("m", "must be a list of strings"),
    ({"m": 1}, "must be a list of strings"),
    (None, "must be a list of strings"),
    (["m", 1], "must be a list of strings"),
])
def test_manifest_errors(tmp_path, order, message):
    (tmp_path / "m.mch").write_text(_matcher("m"))
    manifest = tmp_path / "manifest.yaml"
    manifest.write_text(yaml.safe_dump({"order": order}))
    with pytest.raises(CompileError) as exc:
        ir_emit.emit_manifest(manifest)
    diagnostic, = exc.value.bag.items
    assert diagnostic.code == R042_MANIFEST_ORDER
    assert message in diagnostic.message
    assert diagnostic.span.path == str(manifest)


@pytest.mark.parametrize("use_default", [True, False])
def test_duplicate_matcher_names_across_spec_files_rejected(tmp_path, monkeypatch, use_default):
    specs = tmp_path / "specs"
    specs.mkdir()
    paths = [specs / "a.mch", specs / "b.mch"]
    for path in paths:
        path.write_text(_matcher("m"))
    (specs / "manifest.yaml").write_text(yaml.safe_dump({"order": ["m"]}))
    monkeypatch.setattr(ir_emit, "__file__", str(tmp_path / "ir_emit.py"))

    with pytest.raises(CompileError) as exc:
        if use_default:
            ir_emit.emit_default()
        else:
            ir_emit._emit_paths(paths)
    diagnostic, = exc.value.bag.items
    assert diagnostic.code == R042_MANIFEST_ORDER
    assert "'m'" in diagnostic.message
    assert all(path.name in diagnostic.message for path in paths)


def test_default_compiles_all_direct_specs_in_manifest_order(tmp_path, monkeypatch):
    specs = tmp_path / "specs"
    specs.mkdir()
    (specs / "a.mch").write_text(_matcher("first") + _matcher("second"))
    (specs / "z.mch").write_text(_matcher("third"))
    (specs / "lib").mkdir()
    (specs / "lib" / "unused.mch").write_text("not a matcher")
    (tmp_path / "specs_decl").mkdir()
    (tmp_path / "specs_decl" / "unused.mch").write_text("not a matcher")
    order = ["third", "second", "first"]
    (specs / "manifest.yaml").write_text(yaml.safe_dump({"order": order}))
    monkeypatch.setattr(ir_emit, "__file__", str(tmp_path / "ir_emit.py"))

    artifact = ir_emit.emit_default()

    assert [m["name"] for m in artifact["matchers"]] == order


def _input_btypes(matcher: dict, nodes: list[dict]) -> set[str]:
    out: set[str] = set()
    anchor = matcher["anchor"]
    if anchor["kind"] == "btype":
        out.update(anchor["values"])
    elif anchor["kind"] == "mixed":
        for branch in anchor["branches"]:
            if "btype" in branch:
                out.add(branch["btype"])
    stack = [matcher["root"]]
    seen: set[int] = set()
    while stack:
        nid = stack.pop()
        if nid is None or nid in seen:
            continue
        seen.add(nid)
        node = nodes[nid]
        if node["kind"] == "block_type":
            out.add(node["btype"])
        for key in ("child", "parent", "step", "exit"):
            if key in node:
                stack.append(node[key])
        for key in ("children", "branches"):
            stack.extend(node.get(key, ()))
    return out


def test_production_manifest_order():
    specs = Path(ir_emit.__file__).parent / "specs"
    order = yaml.safe_load((specs / "manifest.yaml").read_text())["order"]
    artifact = ir_emit.emit_default()
    matchers = artifact["matchers"]
    names = [m["name"] for m in matchers]
    assert names == order

    # Automatic structural dependency check: every producer must run strictly
    # before every consumer reading any of its produced btypes (including
    # jetton_transfer and self-edges).
    nodes = artifact["nodes"]
    pos = {name: i for i, name in enumerate(names)}
    inputs = {m["name"]: _input_btypes(m, nodes) for m in matchers}
    for producer in matchers:
        pname = producer["name"]
        produced = set(producer["produces"])
        for consumer in matchers:
            cname = consumer["name"]
            for shared in sorted(produced & inputs[cname]):
                assert pos[pname] < pos[cname], (
                    f"manifest order violation: producer {pname!r} (pos {pos[pname]}) "
                    f"must precede consumer {cname!r} (pos {pos[cname]}) for btype {shared!r}"
                )

    def before(earlier: str, later: str) -> None:
        assert pos[earlier] < pos[later], (
            f"manifest precedence violation: {earlier!r} ({pos[earlier]}) "
            f"must precede {later!r} ({pos[later]})"
        )

    def all_before(earliers: tuple[str, ...], laters: tuple[str, ...]) -> None:
        for e in earliers:
            for l in laters:
                before(e, l)

    def chain(*items: str) -> None:
        for a, b in zip(items, items[1:]):
            before(a, b)

    # Non-structural precedence invariants.
    before("dns_first_bid", "nft_mint")
    all_before(
        ("nft_mint",),
        ("jetton_transfer", "nft_transfer", "telegram_nft_purchase", "nft_put_on_sale", "tonco_deploy_pool"),
    )
    all_before(("ethena_withdrawal_request",), ("jetton_transfer", "jetton_mint"))
    all_before(
        ("tonstakers_delayed_withdrawal", "tonstakers_deposit", "tonstakers_withdraw"),
        ("dedust_withdraw",),
    )
    before("jetton_transfer", "pton_transfer")
    before("dedust_withdraw", "jetton_burn")
    before("dedust_deposit_final", "dedust_deposit_partial")
    before("dedust_v2_swap", "dedust_v2_failed_swap")
    chain("dedust_v2_deposit_final", "dedust_v2_deposit_rejected", "dedust_v2_deposit_partial")
    before("stonfi_v2_provide_final", "stonfi_v2_provide_partial")
    all_before(
        ("dns_purchase",),
        ("change_dns", "dns_edit_content", "dns_release", "nft_transfer"),
    )
    chain("nft_transfer", "telegram_nft_purchase", "telegram_nft_assigned")
    before("getgems_nft_purchase", "nft_put_on_sale")
    before("nft_finish_auction", "nft_cancel_auction")
    before("getgems_auction_bid", "auction_bid")
    all_before(
        ("tgbtc_mint", "tgbtc_burn", "tgbtc_new_key"),
        (
            "tgbtc_mint_log_only",
            "tgbtc_burn_log_only",
            "tgbtc_new_key_log_only",
            "tgbtc_dkg_log_only",
        ),
    )
    all_before(
        (
            "dedust_v2_swap",
            "dedust_v2_failed_swap",
            "ethena_deposit",
            "evaa_supply_jetton",
            "evaa_liquidate",
            "jvault_stake",
            "stonfi_v1_swap",
            "stonfi_v2_provide_final",
            "stonfi_v2_provide_partial",
            "stonfi_v2_swap",
            "tonco_swap",
            "coffee_create_pool_creator",
        ),
        (
            "coffee_mev_protect_hold_funds_jetton",
            "coffee_mev_protect_failed_swap_jetton",
        ),
    )
    all_before(
        (
            "coffee_mev_protect_hold_funds",
            "coffee_mev_protect_failed_swap",
            "coffee_mev_protect_hold_funds_jetton",
            "coffee_mev_protect_failed_swap_jetton",
        ),
        ("coffee_staking_deposit",),
    )
    before("nft_offer_cancel", "nft_offer_cancel_without_fee")
    # Every reader of any dns_claim carrier btype must run before dns_claim.
    dns_claim_carriers = inputs["dns_claim"]
    for name in names:
        if name != "dns_claim" and (inputs[name] & dns_claim_carriers):
            before(name, "dns_claim")
