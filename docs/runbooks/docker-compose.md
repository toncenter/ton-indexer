# Docker Compose с одной базой

Стандартная конфигурация 1.4 использует PostgreSQL 19 с pgton 1.0. Воркер
и API подключаются к одной базе `standalone`. Для запуска нужен Docker
Compose v2 и синхронизированная TON-нода на этой машине.

## Подготовить чистую установку

Если вы запускали 1.3 или тестовую сборку 1.4 с PostgreSQL 18, выделите
новый каталог и новый проект Compose с пустыми томами. Для PostgreSQL 19
используется том `postgres_data_pg19`. Сохраните старые данные до проверки результата.
В корне новой копии репозитория выполните команды один раз.

```bash
git submodule update --init --recursive
cp .env.example .env
mkdir -p private
(umask 077 && openssl rand -hex 24 > private/postgres_password)
```

Задайте в `.env` параметры установки.

- `TON_WORKER_DBROOT` указывает на локальную TON DB. В контейнере она
  монтируется в `/tondb` только для чтения.
- `TON_WORKER_FROM` задаёт первый доступный MC-блок `N`. Проверьте запас
  истории на ноде, включая данные для восстановления трейсов и состояния.
- `TON_INDEXER_IS_TESTNET=1` нужен для testnet.
- `POSTGRES_PUBLISH_PORT=127.0.0.1:5432` ограничит доступ к БД локальной
  машиной. Ограничьте также доступ к API на `TON_INDEXER_API_PORT`.
  Подберите `POSTGRES_ADDITIONAL_ARGS` под доступную память.

## Собрать и запустить

```bash
docker compose config --services
docker compose build
docker compose up -d --no-build --pull never
docker compose ps -a
docker compose logs --tail 50 run-migrations index-worker index-api
```

На машинах с ограниченной памятью передайте при сборке, например,
`docker compose build --build-arg BUILD_JOBS=4`. Дождитесь готовности
`postgres` и успешного завершения `run-migrations` с кодом 0. Только после
этого стартуют `index-worker` и `index-api`. Классификация включена,
ограничение срока хранения истории отключено.

## Проверить результат

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT major, minor, role FROM ton_db_version;
SELECT finalized_mc_seqno FROM _ton_indexer_progress;
SELECT value, live_from, incomplete FROM _ton_state_watermark;
SQL
curl -fsS http://localhost:8081/api/v3/masterchainInfo
```

После появления первых блоков проверьте рост обеих высот. При быстром
старте `incomplete=true` сохраняется, поскольку известны только аккаунты,
изменившиеся с `N`. После перезапуска воркер использует сохранённые
границы. Изменение `TON_WORKER_FROM` не вызовет переиндексацию.

Если нужен полный state, перед первым запуском воркера запустите только
`docker compose up -d postgres run-migrations`. После миграции
[подготовьте снимок](procedures/shard-state-bootstrap.md) на `S`, при
необходимости [загрузите архив](procedures/full-history.md) и восстановите
авторов DNS до публикации снимка. Установите `TON_WORKER_FROM=S+1`
числом и поднимите остальные сервисы.

## Дополнительные профили

- `docker compose --profile metadata up -d --build` запускает только imgproxy в дополнение к основному стеку.
  Задайте `IMGPROXY_KEY` и `IMGPROXY_SALT`. Сервис обращается к внешним адресам изображений.
- `docker compose --profile emulate up -d --build` запускает эмуляцию
  с отдельным Redis.

Для обновления метаданных нужен отдельный сервис, который пишет в
`address_metadata` в PostgreSQL. Существующие данные можно
[скопировать один раз](procedures/shard-state-bootstrap.md#метаданные-адресов).

Для внешнего PostgreSQL см. [README](../../README.md#how-to-point-ton-index-worker-to-existing-postgresql-instance).
Остальные варианты размещения описаны в [руководстве по развёртыванию](../deployment.md).
