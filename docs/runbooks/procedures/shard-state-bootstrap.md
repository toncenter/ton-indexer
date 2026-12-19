# Загрузка снимка state в PostgreSQL 1.4

`ton-smc-scanner` читает состояние шардов из локальной TON DB на высоте
masterchain `S`. Для отдельной базы укажите DSN с ролью `state`, для установки
с одной базой — DSN `standalone`. Мигратор создаёт схему заранее. Scanner
проверяет версию и роль до обращения к ноде. Параметры Kvrocks удалены.

## 1. Подготовить окружение

1. Выберите высоту `S`, для которой нода хранит состояния всех шардов.
   Убедитесь, что `--state-ttl` покрывает весь проход и возможные перезапуски.
   На mainnet обход может занять много часов.
2. Подготовьте новую базу 1.4 с таблицами `_ton_state_snapshot` и
   `_ton_state_scan_ranges`. Остановите процессы, изменяющие её state.
   Подключайтесь напрямую к primary или через прокси с закреплённой
   сессией. Scanner и восстановление DNS удерживают advisory lock
   до завершения процесса.
3. На [хосте ноды](../standard-deployment.md#prepare-ton-node-host) проверьте
   доступ пользователя `validator` к TON DB и PostgreSQL. В его shell задайте
   `S` и `STATE_PG`. Для `standalone` укажите в `STATE_PG` основной DSN.

## 2. Запустить scanner

```bash
export PGPASSFILE=/etc/ton-indexer/pgpass
ulimit -n 1000000

/usr/local/bin/ton-smc-scanner \
  --db /var/ton-work/db \
  --seqno "$S" \
  --pg "$STATE_PG" \
  --max-parallel-batches 8 \
  -t "$(nproc)" \
  --account-states --interfaces
```

Для testnet добавьте `--testnet`. Параллелизм задаётся на каждый шард.
При его увеличении следите за памятью и числом подключений к PostgreSQL.

- `--account-states` записывает последние состояния в `latest_account_states`.
  Код хранится один раз в `account_codes` по `code_hash`.
- `--interfaces` включает определение интерфейсов и разбор методов контрактов.
  Методам нужен распознаваемый словарь в коде. У произвольного контракта
  запись в `contract_methods` может отсутствовать.
- `--accounts-file` ограничивает обход указанными адресами. Этот режим
  подходит для [проверки выборки](../../../tests/pg-state/README.md).
  Отсутствующие в снимке аккаунты пропускаются. Для выборки и запусков
  только с одним из флагов используйте отдельную тестовую базу. Эти
  режимы не создают контрольных точек и не допускают публикации.

## 3. Проверить результат или продолжить после сбоя

Scanner сверяет список шардов с конфигурацией masterchain и проверяет
корни состояний. Перед первой записью он регистрирует высоту, хеш блока,
сеть, глубину данных и все ожидаемые диапазоны в PostgreSQL.
Устаревший аргумент `--working-dir` игнорируется. Файлы прежних запусков
не используются.

```sql
SELECT mc_seqno, mc_root_hash, shard_count, range_count
FROM _ton_state_snapshot;

SELECT shard, count(*) AS expected, count(accounts) AS committed,
       sum(accounts) AS accounts
FROM _ton_state_scan_ranges GROUP BY shard ORDER BY shard;
```

У завершённого диапазона `accounts` содержит количество записанных
аккаунтов, включая ноль для пустого диапазона. `NULL` означает, что
диапазон предстоит обработать. Отметка фиксируется одной транзакцией
с данными. При ошибке разбора аккаунта или записи scanner завершится
с ошибкой. После устранения причины повторите команду с той же базой,
высотой, сетью и `--max-data-depth`. Число потоков и параллелизм можно
менять. Повторный запуск пропустит уже записанные диапазоны.

Дождитесь кода выхода `0` и сообщения `State scan finished successfully`.
Проверьте число шардов и совпадение `expected` и `committed` в каждой строке.

## 4. Восстановить авторов DNS-записей

При наличии архива [восстановите авторов](dns-self-assigned.md)
по истории до `S` включительно. Без архива авторы прежних записей
неизвестны. Отметьте это ограничение в результатах проверки снимка.

При полном снимке утилита сверяет хеш архивного MC-блока на `S` и
сохраняет в одной транзакции авторов, начало проверенного диапазона
и число найденных записей. Пробный запуск `-dry-run` не отмечает готовность.

## 5. Опубликовать снимок один раз

Дождитесь завершения scanner и восстановления DNS. Из корня репозитория
запустите команду для полного архива.

```bash
psql -X -d "$STATE_PG" -v seqno="$S" -f ton-index-worker/ton-index-postgres/init-state-watermark.sql
```

Для частичного архива добавьте перед `-f` параметр `-v first="$N"`,
совпадающий с `-from` при восстановлении DNS. Только при осознанном
старте без истории укажите `-v first=0`. В этом случае в базе сохраняется
`dns_from=0` и выводится предупреждение об отсутствии сведений об авторах.

Скрипт проверяет завершение всех диапазонов, результат восстановления DNS,
число и высоту аккаунтов, наличие кода по `code_hash`. На большой базе
для этого потребуется полный проход по `latest_account_states`.
При успехе скрипт создаёт одну строку с `value=S` и новым `writer_epoch`.
Ошибки откатывают транзакцию. Повторный запуск не заменяет поколение.
После публикации scanner и загрузка авторов в эту базу запрещены.
Порядок инициализации истории и запуска воркеров описан в [инструкции по live-индексации](live-indexing.md).

```sql
SELECT value, writer_epoch, dns_from, dns_writers
FROM _ton_state_watermark JOIN _ton_state_snapshot USING (id);
```

## 6. Подготовить справочники перед переключением API

Запускайте команды из корня репозитория. В `STATE_PG` укажите DSN
`state` или `standalone`. Для доступа к PostgreSQL используйте `PGPASSFILE`.

### Названия маркетплейсов

Подготовьте вручную CSV с заголовком `address,name`. Укажите адрес
в формате `workchain:hex` и непустое имя. Повторная загрузка меняет
только перечисленные адреса. Дубликаты адресов отклоняют весь файл.

```bash
psql -X -d "$STATE_PG" \
  -f ton-index-worker/ton-index-postgres/import-marketplace-names.sql < names.csv
```

### Метаданные адресов

Для новой установки этот шаг можно пропустить. При переходе с 1.3
остановите обновления в старом хранилище на время копирования. Выберите
источник, куда писал metadata-fetcher. При включённом Kvrocks PostgreSQL
может не содержать актуальных данных.

```bash
(cd ton-index-go && go build -o ../build/import-address-metadata ./cmd/import-address-metadata)

# Источник PostgreSQL
build/import-address-metadata -pg "$STATE_PG" -source-pg "$OLD_PG"

# Источник Kvrocks, прямой адрес host:port
build/import-address-metadata -pg "$STATE_PG" -source-kvrocks "$OLD_KVROCKS"
```

Для Kvrocks при необходимости задайте `KVROCKS_USER`, `KVROCKS_PASSWORD`
через окружение и номер базы через `-source-db`. Вместе с каждым ключом
`ton-index:v1:address_metadata:*:payload` утилита читает одноимённые ключи
с суффиксами `:is_nsfw` и `:is_scam`. Если флагов нет, значение по умолчанию
для обоих — `false`. Импорт сохраняет поля
по ключу `(address,type)`, включая сроки действия и `reindex_allowed`
(по умолчанию `true`, если поле отсутствует). Более свежие строки по
`updated_at` сохраняются. При ошибке все изменения импорта откатываются.

В свежих базах 1.4 оба столбца создаёт мигратор. Если тестовую базу
`state` или `standalone` создали до этапа 8.3, перед импортом и запуском API
один раз выполните в ней

```sql
ALTER TABLE address_metadata
    ADD COLUMN IF NOT EXISTS is_nsfw boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS is_scam boolean NOT NULL DEFAULT false;
```

Если метаданные уже загружены из Kvrocks старой утилитой, повторите
импорт из того же источника для восстановления флагов.

Сверьте число прочитанных и применённых записей в логе и выборку в
целевой базе. Для Kvrocks возможны повторы ключей при `SCAN`.

```sql
SELECT count(*) FROM marketplace_names;
SELECT type, count(*), count(*) FILTER (WHERE NOT reindex_allowed), max(updated_at)
FROM address_metadata GROUP BY type ORDER BY type;
```
