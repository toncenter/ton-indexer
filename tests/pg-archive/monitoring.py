"""Exercise sql_exporter queries against a completed, isolated archive run."""
import os
from pathlib import Path
import re
import subprocess

TEMPLATES = Path(__file__).resolve().parents[2] / "monitoring/ansible/roles/exporter_common/templates"


def queries(name):
    template = (TEMPLATES / f"ton_classifier_{name}.collector.yml.j2").read_text()
    default = (TEMPLATES.parents[1] / "sql_exporter/defaults/main.yml").read_text()
    lease = re.search(r"classifier_stale_claim_seconds: (\d+)", default).group(1)
    template = template.replace("{{ classifier_stale_claim_seconds }}", lease)
    return [part.split(";")[0] + ";" for part in template.split("query: |")[1:]]


def main():
    first, last = int(os.environ["A"]), int(os.environ["B"])
    progress, = queries("progress")
    queue, failures = queries("queue")
    # Both missing markers and unresolved writes break the prefix. The
    # last marker alone must not hide a hole. Stale claims are eligible.
    sql = f"""
    BEGIN;
    {progress}
    INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES (1,{last});
    {progress}
    DELETE FROM _blocks_classified WHERE mc_seqno={first + 2};
    {progress}
    INSERT INTO _blocks_classified VALUES ({first + 2});
    DELETE FROM _blocks_classified WHERE mc_seqno={last};
    {progress}
    INSERT INTO _classifier_block_issues(mc_seqno,reason) VALUES ({first+1},'live_write_pending');
    {progress}
    INSERT INTO _classifier_tasks(mc_seqno,claimed_at,start_after) VALUES
      ({first},NULL,now() + interval '1 hour'),
      ({first+1},now(),NULL),
      ({first+2},now() - interval '1 hour',NULL),
      ({first+3},NULL,NULL);
    {queue}
    {failures}
    ROLLBACK;
    """
    lines = subprocess.check_output(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], input=sql, text=True).splitlines()
    assert lines[:6] == ["-1|-1|0", f"{last}|0|0", f"{first+1}|{last-first-1}|0",
                         f"{last-1}|1|0", f"{first}|{last-first}|1",
                         f"4|2|1|1|1|{first}|{first+3}"], lines
    print("classifier coverage and task queue OK")


if __name__ == "__main__":
    main()
