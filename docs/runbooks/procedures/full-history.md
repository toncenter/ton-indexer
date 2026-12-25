# Архивная индексация в PostgreSQL 1.4

Задайте последний MC-блок архива `S`. Для полного архива нужна нода с
историей с блока 1, для запуска live со снимка нужны состояния всех шардов
на `S`. Обеспечьте достаточный срок хранения в CellDB на всё время импорта и
догоняющей индексации. Зарезервируйте место для тел сообщений, вторичных
индексов, WAL и резервных копий.

## 1. Подготовить базу истории

Для одной базы задайте `ROLE=standalone` и `HISTORY_PG=$PG`. При раздельном
хранении задайте `ROLE=cold` и `HISTORY_PG=$COLD_PG`. Отдельную базу
`state` создайте мигратором с `--role state`. Установите pgton 1.0 на всех узлах
и укажите пароль в `PGPASSFILE`.

```bash
ton-index-postgres-migrate --pg "$HISTORY_PG" --role "$ROLE" \
  --no-create-indexes
```

Если места достаточно, можно сразу создать индексы, убрав
`--no-create-indexes`. Выберите размер партиции `P` в MC-блоках и
используйте его при всех дальнейших запусках на этой базе.

## 2. Загрузить непересекающиеся диапазоны

Разбейте `1…S` на диапазоны `A…B` с обеими границами включительно. Для
каждого запустите отдельный процесс со своим рабочим каталогом `WORK`.
Ноде нужна также история до `A` для восстановления начатых ранее трейсов.

```bash
ton-index-postgres --pg "$HISTORY_PG" --db "$TON_DB" --working-dir "$WORK" \
  --from "$A" --to "$B" --no-leader --enable-classifier \
  --pg-partition-size-mc-seqnos "$P"
```

В этом режиме воркер сам создаёт партиции диапазона, пишет только историю
и оставляет `finalized_mc_seqno` без изменений. Не указывайте `--state-pg`
и `--pg-manage-partitions`. Можно параллельно выполнить обход аккаунтов
[сканером на высоте S](shard-state-bootstrap.md). Восстановление DNS
и публикацию отложите до готовности истории.

При сбое повторите исходную команду. Она пропустит записанные блоки.
`--force --enable-classifier` заменит и ручные исправления действий.

## 3. Проверить архив и классификацию

Дождитесь завершения всех импортов. Если откладывали индексы, создайте их
до восстановления DNS и запуска API.

```bash
ton-index-postgres-migrate --pg "$HISTORY_PG" --role "$ROLE"
psql -X -d "$HISTORY_PG" -c 'ANALYZE'
```

При загрузке с `--enable-classifier` действия записаны вместе с блоками.
Для диапазона, загруженного без флага, выполните
[явную классификацию](action-classifier.md#запуск-явных-задач) в режиме
офлайн с `--no-leader`. Проверьте отсутствие отложенных задач.
База не хранит отдельную границу классификации.

При остановленных архивных воркерах один раз из корня репозитория
зафиксируйте границу непрерывной истории.

```bash
psql -X -d "$HISTORY_PG" -v first=1 -v last="$S" \
  -f ton-index-worker/ton-index-postgres/init-archive-progress.sql
```

Скрипт проверяет наличие каждого MC-блока. При пропусках дозагрузите
соответствующие диапазоны и повторите проверку. Для частичного архива
укажите фактический первый блок и используйте его также для DNS и снимка.

## 4. Перейти на live

1. Завершите [сканирование, восстановление авторов DNS и публикацию снимка](shard-state-bootstrap.md)
   на том же `S`. В `standalone` укажите `STATE_PG=$HISTORY_PG`.
2. Если нужна hot, [инициализируйте её из cold](hot-cold.md) до запуска
   live. Для `cold + state` этот шаг пропустите.
3. Убедитесь, что границы истории и state равны `S`. Запустите
   [live-индексацию](live-indexing.md) с `N=$((S + 1))` и прежним размером
   партиций. В `standalone` и `cold + state` добавьте к соответствующей
   команде `--pg-partition-size-mc-seqnos "$P"`.

## Дополнительные индексы для внешних читателей действий

Для поиска участников по `action_id` сначала найдите действие в `actions`,
затем соедините его с `action_accounts` по `(trace_id, action_id, trace_mc_seqno_end)`.
Поиск только по `action_accounts.action_id` или `actions.end_lt` может читать
партиции целиком. Для выдачи по LT API использует `trace_end_lt`.

Если план конкретного запроса требует прежнего индекса, выполните только
нужную команду в соответствующей базе истории. Команды сохраняют первичный
ключ и данные, включая уже заполненные партиции. Планируйте окно обслуживания,
поскольку обычный `CREATE INDEX` блокирует запись. После построения проверьте
план запроса через `EXPLAIN (ANALYZE, BUFFERS)`.

```sql
CREATE INDEX IF NOT EXISTS action_accounts_index_1 ON action_accounts (action_id);
CREATE INDEX IF NOT EXISTS action_accounts_index_2 ON action_accounts (trace_id, action_id);
CREATE INDEX IF NOT EXISTS action_accounts_index_3 ON action_accounts
    (account, trace_end_utime, trace_id, action_end_utime, action_id);
CREATE INDEX IF NOT EXISTS action_accounts_full_lt_idx ON action_accounts
    (account, trace_end_lt, trace_id, action_end_lt, action_id, trace_mc_seqno_end);
CREATE INDEX IF NOT EXISTS actions_index_3 ON actions (end_lt);
```
