# Варианты развёртывания

TON Indexer поддерживает три базовых варианта развёртывания. Дополнительные
возможности — shard state bootstrap, полная история, action classifier и
разделение hot/cold — выбираются отдельно и не образуют самостоятельные
топологии.

1. **Docker Compose.** Подходит для локальной разработки и тестовых окружений и
   не рекомендуется для production. PostgreSQL, Kvrocks, Redis event-cache,
   index worker и API запускаются на одной машине с
   TON-нодой. Индексация начинается с текущей или явно выбранной точки и
   продолжается вперёд без архивной истории и shard state snapshot. Классификация
   actions входит в стандартный Compose stack и включена по умолчанию: сервис
   `index-worker` запускается с `--enable-classifier`.
   См. [Docker Compose runbook](runbooks/docker-compose.md).

2. **Standard deployment.** Компоненты запускаются через systemd без
   автоматического failover. TON-нода и обслуживающий её worker находятся на
   одной машине, потому что worker читает локальную TON node DB. PostgreSQL,
   Kvrocks и API разворачиваются на отдельных machines. По умолчанию worker
   начинает индексировать вперёд с выбранного masterchain seqno. См.
   [standard deployment runbook](runbooks/standard-deployment.md).

3. **High availability deployment.** Используются несколько пар TON-нода +
   worker, отказоустойчивые PostgreSQL и Kvrocks, несколько API instances и
   внутренние load balancers. Live workers работают в leader/standby mode, а
   каждый компонент имеет резервный instance в другом failure domain. См.
   [HA runbook](runbooks/high-availability.md).

## Дополнительные возможности

### Shard state bootstrap

`ton-smc-scanner` однократно загружает полный current state аккаунтов на момент
выбранного masterchain seqno `S`. Эта возможность нужна, если окружение должно
сразу получить состояния аккаунтов, которые не изменялись после начала live
индексации.

Bootstrap можно добавить к standard или HA deployment. Общий порядок запуска
описан в [shard state bootstrap procedure](runbooks/procedures/shard-state-bootstrap.md),
а точки подключения — в разделах
[standard deployment](runbooks/standard-deployment.md#shard-state-bootstrap) и
[HA deployment](runbooks/high-availability.md#shard-state-bootstrap).

### Полная история

Если PostgreSQL должен содержать blockchain history начиная с masterchain seqno
`1`, до перехода в live mode выполняется archive backfill с одной или нескольких
архивных TON-нод. Процедура также включает shard state bootstrap, проверку gaps,
опциональную историческую классификацию actions и отложенное создание тяжёлых
indexes.

Порядок описан в
[full-history procedure](runbooks/procedures/full-history.md). Для HA topology
дополнительные шаги собраны в
[HA-варианте с полной историей](runbooks/high-availability.md#full-history).

### Action classifier

Классификация преобразует traces в actions. Live-классификация включается
в worker флагом `--enable-classifier`. В standard и HA deployment она
опциональна, в Docker Compose включена по умолчанию.

Для реклассификации используется общая очередь `_classifier_tasks` в БД
`--pg`. В паре hot/cold передавайте hot в `--pg`, а cold в `--pg-cold`
при загрузке и обработке. Для одной БД опустите `--pg-cold`. Например,
загрузить файл и обработать всю доступную очередь можно одной командой.

```bash
ton-index-postgres --db "$TON_DBROOT" --working-dir "$TASK_WORKDIR" \
  --pg "$POSTGRES_DSN" --pg-cold "$COLD_DSN" \
  --mch-enqueue-traces traces.tsv --mch-task-mode --mch-task-once
```

Выберите один источник заданий. Без `--mch-task-mode` команда только
пополняет очередь. Для загрузки без обработки архив и рабочий каталог не нужны.

- `--mch-enqueue-traces FILE` принимает по одному base64 trace_id на строку.
  Через табуляцию можно добавить номер блока для сортировки. Без него
  загрузчик ищет начало трейса сначала в hot, затем в cold. Если метаданных
  пока нет, задание остаётся в очереди без номера блока.
- `--mch-enqueue-blocks FILE` принимает по одному номеру masterchain-блока
  на строку и ставит в очередь завершённые в этих блоках трейсы.
- `--mch-enqueue-range A B` выбирает завершённые трейсы, начало и конец
  которых лежат в диапазоне от A до B включительно.

**При обновлении** замените старый вызов `--mch-enqueue-range A B` для
первичной классификации истории или восстановления пропусков на
`--mch-repair-range A B`. Только этот режим создаёт задания на целые блоки
и восстанавливает маркеры `_blocks_classified`. Если в строке очереди
заполнены оба поля, `trace_id` всегда задаёт область записи. Перед загрузкой
таких строк обновите все обработчики очереди.

Для продолжения уберите аргумент загрузки и повторите команду. Задания
распределяются между процессами. `--mch-task-once` завершает проход, когда
доступные задания исчерпаны. Проверьте в логе `MCH tasks` значения
`completed`, `deferred` и `remaining`. Счётчик `failed` входит в `deferred`.
Остаток включает задания других обработчиков и отложенные повторы.
После аварии захваченные задания вновь доступны по истечении аренды
(по умолчанию 2560 секунд). Без `--mch-task-once` обработчик продолжает опрос.

Для cold обработчик сначала фиксирует результат в cold, затем подтверждает
задание в hot. Повторный запуск пропускает совпадающие данные.
Завершение задания подтверждает локальную запись. Перед повторным прогоном
по тем же трейсам после удаления hot-партиции убедитесь, что cold применил
предыдущие изменения из hot. Проверка репликации описана в
[инструкции hot/cold](runbooks/procedures/hot-cold.md).

### Hot/cold разделение

При большом объёме полной истории архивные и live-данные можно разделить между
cold и hot PostgreSQL clusters. Это дополнительная оптимизация хранения, а не
обязательная часть full-history или HA deployment. По умолчанию вся история и
новые данные могут храниться в одном PostgreSQL cluster.

Порядок подготовки databases, logical replication, partitions и API описан в
[hot/cold procedure](runbooks/procedures/hot-cold.md).

### Streaming API

`ton-trace-emulator` и `ton-streaming-go` передают pending, confirmed и
finalized updates через SSE и WebSocket. Для них нужен отдельный Redis, а для
enrichment address book и metadata — Kvrocks работающего индексатора.
Сборка и запуск через systemd описаны в
[Streaming API procedure](runbooks/procedures/streaming.md).
