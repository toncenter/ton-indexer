# Развёртывание TON Indexer 1.4

Для первого запуска с одной базой используйте [Docker Compose](runbooks/docker-compose.md)
или [systemd](runbooks/standard-deployment.md). Воркер читает локальную базу
TON-ноды. Для PostgreSQL и API можно выделить отдельные машины.

Версия 1.4 требует чистых баз и новой индексации. Мигратор поддерживает только
patch-обновления одной линии. При переходе с 1.3 сохраните старую установку
до проверки новой. Для метаданных и названий маркетплейсов есть
[отдельная процедура](runbooks/procedures/shard-state-bootstrap.md#6-подготовить-справочники-перед-переключением-api).

## Размещение данных

Роль каждой базы задаётся при создании схемы через `ton-index-postgres-migrate --role`
и сохраняется в `ton_db_version`. В таблице `PG`, `HOT`, `COLD` и `STATE` обозначают
DSN соответствующих баз. Показаны только параметры подключения.

| Конфигурация | Первый воркер | Второй воркер | API |
| --- | --- | --- | --- |
| `standalone` | `--pg PG` | — | `-pg PG` |
| `cold + state` | `--pg COLD --state-pg STATE` | — | `-pg COLD -pg-state STATE` |
| `hot + state` | `--pg HOT --state-pg STATE` | — | `-pg HOT -pg-state STATE` |
| `hot + cold + state` | `--pg HOT --state-pg STATE` | `--pg COLD` | `-pg COLD -pg-hot HOT -pg-state STATE` |

`standalone` и `cold` сохраняют всю загруженную историю. В `hot` можно ограничить
срок хранения. При работе без cold API обслуживает только сохранённый диапазон
и не зависит от публикации split. В схеме с тремя базами каждый воркер
читает TON DB и сам записывает свою историю. Только первый обновляет state.

## Выбор начальной точки

| Что требуется | Порядок запуска |
| --- | --- |
| Быстро начать с блока `N` | Создать пустые базы и [запустить воркер](runbooks/procedures/live-indexing.md) с `--from N`. Текущее состояние появится только для затронутых аккаунтов. |
| Полный state на `S` без старой истории | [Загрузить снимок](runbooks/procedures/shard-state-bootstrap.md), опубликовать с `first=0` и начать с `S + 1`. |
| История до `S` и полный state | [Загрузить архив](runbooks/procedures/full-history.md), проверить диапазон, подготовить снимок на том же `S`, восстановить авторов DNS и опубликовать state. |
| Ограниченная история и отдельный архив | После подготовки cold и state [инициализировать hot](runbooks/procedures/hot-cold.md) и запустить оба воркера. |

Для резервных воркеров, проверки лидерства и восстановления после смены
primary используйте [руководство по HA](runbooks/high-availability.md).
Устройство хранения и границы видимости описаны в [архитектуре](architecture.md).

## Дополнительные компоненты

- [Классификация действий](runbooks/procedures/action-classifier.md) включается
  флагом `--enable-classifier` на каждом нужном воркере. В Compose она включена.
- [API, streaming и эмуляция](../tests/pg-api/README.md) читают данные для
  обогащения из `standalone` или `state`. Для pending, [потоковых событий](runbooks/procedures/streaming.md)
  и эмуляции используется Redis.
- [Webhooks](../ton-webhooks/README.md#source) читают `standalone` или `hot + state`.
  Подключение к cold для них не предусмотрено.
- [Мониторинг](../monitoring/README.md) показывает границы истории и state,
  отставание hot от cold, heartbeat и состояние очереди ручной классификации.
