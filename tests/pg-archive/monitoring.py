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
    first = int(os.environ["A"])
    queue, failures = queries("queue")
    sql = f"""
    BEGIN;
    INSERT INTO _classifier_tasks(mc_seqno,claimed_at,start_after) VALUES
      ({first},NULL,now() + interval '1 hour'),
      ({first+1},now(),NULL),
      ({first+2},now() - interval '1 hour',NULL);
    INSERT INTO _classifier_tasks(trace_id,trace_sort_seqno) VALUES (repeat('a',64)::tonhash,{first+3});
    {queue}
    {failures}
    ROLLBACK;
    """
    lines = subprocess.check_output(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], input=sql, text=True).splitlines()
    assert lines[0] == f"4|2|1|1|1|{first}|{first+3}", lines
    total, broken, retryable = map(int, lines[1].split("|"))
    assert total == broken + retryable, lines
    print("classifier task queue and failure counts OK")


if __name__ == "__main__":
    main()
