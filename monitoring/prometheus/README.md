# Prometheus integration

`playbooks/render_prometheus.yml` renders and deploys one bundle for the stack
defined by `monitoring_stack_name`.

For the example `ton_index` inventory, the local and installed layouts are:

```text
monitoring/build/prometheus/ton_index/       /etc/prometheus/ton-indexer/ton_index/
├── scrape_configs.yml                      ├── scrape_configs.yml
├── prometheus.integration.yml              ├── prometheus.integration.yml
└── file_sd/                                └── file_sd/
    ├── node_exporters.json                     ├── node_exporters.json
    ├── postgres_exporters.json                 ├── postgres_exporters.json
    ├── kvrocks_exporters.json                  ├── kvrocks_exporters.json
    ├── sentinel_exporters.json                 ├── sentinel_exporters.json
    └── sql_exporters.json                      └── sql_exporters.json
```

The generated jobs are:

- `node_exporter_<stack>`
- `postgres_exporter_<stack>`
- `kvrocks_exporter_<stack>`
- `sentinel_exporter_<stack>`
- `sql_exporter_<stack>`
- `sql_exporter_internal_<stack>`
- `ton_webhooks_<stack>` (empty until `prometheus_webhooks_targets` is configured)

Infrastructure targets receive `environment`, `cluster`, `tier`, `instance`, and
`service` labels. Webhook targets receive `environment` and `service`; instance
is the target host:port, and network/role come from the application. The generated files contain no database or Kvrocks
passwords.

Run from `monitoring/ansible`:

```bash
ansible-playbook -i inventories/ton_index/hosts.yml \
  playbooks/render_prometheus.yml
```

The deploy role adds this explicit top-level include to the existing
Prometheus configuration:

```yaml
scrape_config_files:
  - /etc/prometheus/ton-indexer/ton_index/scrape_configs.yml
```

Explicit paths are used because Prometheus does not accept a wildcard in
`scrape_config_files`. Existing includes belonging to other software or
independently deployed stacks are preserved.

The role validates the complete Prometheus configuration with `promtool`,
restarts the configured service only after a change, and waits for
`http://127.0.0.1:9090/-/ready`.

## Webhooks

Set `prometheus_webhooks_targets` to private metrics host:port addresses for
**every API and worker replica**, default `[]`. The renderer adds
`file_sd/ton_webhooks.json` and `ton-webhooks.rules.yml` to each bundle.
The deploy role installs one shared rules file at
`/etc/prometheus/ton-indexer/ton-webhooks.rules.yml` and includes it in the
existing top-level `rule_files`. Rules aggregate by environment/network;
different service databases in the same network require different stack names.
Keep existing `scrape_config_files` and `rule_files` in YAML block-list format.
Other stacks' includes and rules are preserved; the shared rules are loaded once.

The generated integration snippet contains both top-level keys for manual
integration. Alertmanager routes are configured by the existing monitoring
installation. Ports, metric semantics, thresholds and runbook:
[ton-webhooks monitoring](../../ton-webhooks/README.md#monitoring).

Validate from the repository root (also run in CI):

```sh
docker run --rm --entrypoint /bin/promtool -w /rules \
  -v "$PWD/monitoring/prometheus:/rules:ro" prom/prometheus:v3.2.1 \
  check rules ton-webhooks.rules.yml
docker run --rm --entrypoint /bin/promtool -w /rules \
  -v "$PWD/monitoring/prometheus:/rules:ro" prom/prometheus:v3.2.1 \
  test rules ton-webhooks.test.yml
```
