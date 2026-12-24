# Live-индексация в PostgreSQL 1.4

Установите pgton 1.0 на всех серверах PostgreSQL, включая реплики.
Для каждой новой базы выполните `ton-index-postgres-migrate --pg "$DSN" --role "$ROLE"`.
По умолчанию мигратор создаёт `standalone`. Воркер читает роль из `ton_db_version`.
Используйте DSN для записи на primary и отдельный рабочий каталог для каждого процесса.

| Роль базы `--pg` | Без `--state-pg` | С `--state-pg` |
| --- | --- | --- |
| `standalone` | История и state | Ошибка |
| `cold` | Только история | История и отдельный state |
| `hot` | Ошибка | История и отдельный state |

Для `--state-pg` подходит только роль `state`. Недоступность обязательной
базы останавливает запись. Опция `--enable-classifier` включает запись
действий в транзакции истории.

## Первый запуск

**Быстрый старт.** Для пустых баз без архива и снимка задайте первый
MC-блок `N`. Воркер со state установит обе границы в `N − 1`. В state
появятся только аккаунты, менявшиеся начиная с `N`. Признак
`incomplete=true` сохраняется при перезапусках.

**Старт со снимка.** Выберите высоту `S`. Если нужна история до `S`,
загрузите архив в `standalone` или `cold`, остановите архивные воркеры и
один раз проверьте непрерывность загруженного диапазона.

```bash
psql -X -d "$HISTORY_PG" -v first=1 -v last="$S" \
  -f ton-index-worker/ton-index-postgres/init-archive-progress.sql
```

[Подготовьте и опубликуйте снимок](shard-state-bootstrap.md) на той же
высоте в `standalone` или `state`. Без архива пропустите инициализацию
прогресса истории и укажите `first=0` при публикации снимка. Воркер сам
установит начальную границу пустой истории в `S`. В обоих случаях
`N = S + 1`.

**Только для схемы с тремя базами.** После подготовки архива и снимка,
до запуска обоих воркеров, перенесите из cold в пустую hot шесть таблиц
валидаторов, `pq_key_publications` и `dns_auction_events`. Скрипт сверяет высоты
и хеши блока `S`, проверяет содержимое всех восьми таблиц и фиксирует границу hot
в одной транзакции с их загрузкой.

```bash
export COLD_PG HOT_PG STATE_PG
ton-index-worker/ton-index-postgres/init-hot-history.sh "$S"
```

## Запуск воркеров

Одна база или две базы с общей историей. Выберите одну из команд.

```bash
ton-index-postgres --db /tondb --working-dir "$WORKDIR" --from "$N" \
  --pg "$PG" --enable-classifier --pg-manage-partitions --pg-partition-retention-mc-seqnos 0

ton-index-postgres --db /tondb --working-dir "$WORKDIR" --from "$N" \
  --pg "$COLD_PG" --state-pg "$STATE_PG" --enable-classifier \
  --pg-manage-partitions --pg-partition-retention-mc-seqnos 0
```

Для `hot + state` без архива выполните только первую команду ниже.
API в этой схеме подключается с `-pg "$HOT_PG" -pg-state "$STATE_PG"`.
Он не ждёт split и видит только сохранённую историю.

Для трёх баз запустите обе команды в отдельных процессах. Задайте окно
хранения hot в MC-блоках. Для cold сохраните размер партиций архива.

```bash
ton-index-postgres --db /tondb --working-dir "$HOT_WORKDIR" --from "$N" \
  --pg "$HOT_PG" --state-pg "$STATE_PG" --enable-classifier \
  --pg-manage-partitions --pg-partition-retention-mc-seqnos "$RETENTION"

ton-index-postgres --db /tondb --working-dir "$COLD_WORKDIR" --from "$N" \
  --pg "$COLD_PG" --enable-classifier --pg-manage-partitions \
  --pg-partition-size-mc-seqnos "$P" --pg-partition-retention-mc-seqnos 0
```

## Лидерство и простой

Во всех четырёх конфигурациях воркер получает лидерство в базе истории,
когда готов первый блок для записи. Ожидание отставшей ноды не занимает
лидерство. Пока идёт запись истории или state, воркер обновляет heartbeat
каждые 5 секунд. Через 20 секунд после последнего обновления другой воркер
может продолжить индексацию. Имя прежнего лидера остаётся в строке до смены
владельца, поэтому проверяйте и время обновления.

```sql
SELECT leader_worker_id, clock_timestamp() - last_heartbeat AS heartbeat_age
FROM _ton_indexer_leader WHERE id = 1;
```

Если во время простоя сменился лидер, прежнему процессу потребуется
перезапуск с сохранённых границ. Настройте автоматический перезапуск
воркера при выходе с ошибкой.

## Ротация партиций hot

Включите `--pg-manage-partitions` и задайте положительное значение
`--pg-partition-retention-mc-seqnos`. При запуске и после продвижения
`F_hot` воркер проверяет границу split на отдельном соединении.
Между проверками проходит не менее пяти секунд.

Воркер сначала публикует границу для API, затем отдельной транзакцией
удаляет целые партиции с правой границей до `F_hot − retention` включительно.
За один проход он обрабатывает до 16 диапазонов. При блокировке или большом
отставании повторяет проверку даже без новых блоков. При нулевом retention,
в cold и в standalone ротация и публикация split отключены.

Проверить границу и оставшиеся партиции в hot можно следующими запросами.

```sql
SELECT seqno, lt, utime FROM _ton_hot_cold_split WHERE id = 1;
SELECT inhrelid::regclass FROM pg_inherits WHERE inhparent = 'blocks'::regclass;
```

## Проверка и восстановление

Выполните первый запрос в каждой базе истории, второй — в базе state.
В `standalone` оба запроса выполняются в одной базе.

```sql
SELECT finalized_mc_seqno AS f FROM _ton_indexer_progress WHERE id = 1;
SELECT value AS w, live_from, incomplete, writer_epoch FROM _ton_state_watermark WHERE id = 1;
```

`F` — граница непрерывной истории, `W` — последний применённый блок state.
При штатной работе воркера со state `F ≤ W`. Отдельный cold продвигается
независимо. Перед первым запуском трёх баз со снимка проверьте
`F_hot = F_cold = W = S`.

После сбоя перезапустите воркер с теми же подключениями. Сохранённые
границы имеют приоритет над `--from`. Воркер со state продолжит с
`min(F, W) + 1` и дополнит отстающую базу, cold без state — с `F + 1`.
При потере границы на заполненной базе проверьте резервные копии.
Не устанавливайте watermark вручную по высоте истории.
