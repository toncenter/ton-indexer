"""Check the actual scanner writer on a private database or a fresh pgton scratch schema."""
import asyncio
import os
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ton-index-postgres/test"))
from pg_connection_actor import fault, temporary_server
from full_scan import full_scan


def exercise(binary, env, psql, order, create_indexes=None):
    def sql(query):
        return subprocess.check_output([psql, "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", query],
                                       env=env, text=True).strip()

    def write(mode):
        subprocess.run([binary, mode], env=env, check=True, timeout=20)

    def pagination_ids():
        return {table: sql(f"SELECT address,id FROM {table} ORDER BY address") for table in
                ("jetton_masters", "jetton_wallets", "nft_collections", "nft_items",
                 "multisig", "multisig_orders", "vesting_contracts")}

    def unique_ids():
        return set(sql("""SELECT i.indrelid::regclass FROM pg_index i
            JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
            WHERE a.attname='id' AND i.indisunique AND i.indisvalid AND i.indnkeyatts=1
              AND i.indpred IS NULL AND NOT i.indisprimary""").splitlines())

    if env["PGDATABASE"] == "state":
        assert not sql("""SELECT table_name FROM information_schema.columns WHERE table_schema='public' AND (
            column_name='destroyed' OR (table_name='latest_account_states' AND column_name IN ('id','timestamp'))
            OR (table_name='nominator_pools' AND column_name='id'))""")
    sql("ALTER TABLE nft_items ADD CONSTRAINT reject_fixture CHECK (false)")
    write("reject")
    for table in ("nft_items", "multisig", "vesting_contracts", "vesting_whitelist"):
        assert sql(f"SELECT count(*) FROM {table}") == "0"
    sql("ALTER TABLE nft_items DROP CONSTRAINT reject_fixture")
    asyncio.run(fault(binary, env, "lost-commit", client_mode=order))
    owners = "SELECT string_agg(right(real_owner::text,1),'' ORDER BY address::text) FROM nft_items"
    assert sql(owners) == "786"
    assert sql("SELECT domain FROM dns_entries") == "example.ton"
    assert sql("SELECT token_name FROM telemint_nft_items") == "example"
    assert sql("SELECT sold_query_id, jetton_price_dict->>'test' FROM getgems_nft_sales") == f"{2**64-1}|123"
    assert sql("""SELECT coalesce(encode(tonhash_send(public_key), 'hex'), 'NULL')
                  FROM getgems_nft_auctions ORDER BY address""").splitlines() == [
        "NULL", "00" * 32, "00" * 31 + "ff", "ff" * 32, "NULL", "NULL"]
    assert sql("SELECT cardinality(signers) FROM multisig") == "2"
    assert sql("SELECT cardinality(signers), order_boc IS NOT NULL FROM multisig_orders") == "2|t"
    assert sql("SELECT active_nominators->0->>'balance' FROM nominator_pools") == "99"
    assert sql("SELECT pool_type,dex FROM dex_pools") == "stable|dedust"
    assert sql("SELECT count(*) FROM vesting_whitelist") == "2"
    ids = pagination_ids()
    assert all(ids.values())
    if create_indexes:
        assert not unique_ids().intersection(ids)
        subprocess.run(create_indexes, env=env, check=True)
    assert ids.keys() <= unique_ids()
    write("empty")
    write(order)
    assert pagination_ids() == ids
    assert sql("SELECT count(*) FROM vesting_whitelist") == "0"
    assert sql("SELECT source_mc_seqno FROM vesting_contracts") == "102"
    assert sql(owners) == "786"
    assert sql("SELECT count(*) FROM _ton_state_watermark") == "0"
    print(order, "snapshot ownership, rollback, retry and source heights OK")


def main():
    binary, scanner, migrate, initdb, pg_ctl = sys.argv[1:]
    if os.geteuid() == 0:
        return 77
    psql = str(Path(initdb).with_name("psql"))
    with temporary_server(initdb, pg_ctl) as env:
        full_scan(binary, scanner, migrate, env, psql)
        for role in ("state", "standalone", "cold", "hot"):
            subprocess.run([psql, "-Xq", "-c", "CREATE DATABASE " + role], env=env, check=True)
            db = dict(env, PGDATABASE=role)
            init = [migrate, "--pg", "dbname=" + role, "--role", role]
            subprocess.run(init + (["--no-create-indexes"] if role == "state" else []), env=db, check=True)
            if role == "state":
                exercise(binary, db, psql, "items-first", create_indexes=init)
            elif role == "standalone":
                exercise(binary, db, psql, "markets-first")
            else:
                proc = subprocess.run([scanner, "--pg", "dbname=" + role, "--db", "unused", "--account-states",
                                       "--seqno", "101"], env=db, timeout=10, text=True, capture_output=True)
                assert proc.returncode == 2 and "state or standalone" in proc.stderr, proc.stderr
    return 0


if __name__ == "__main__":
    sys.exit(main())
