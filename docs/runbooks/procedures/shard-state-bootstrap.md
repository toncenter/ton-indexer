# Загрузка снимка state в PostgreSQL 1.4

`ton-smc-scanner` читает состояние шардов из локальной TON DB на высоте
masterchain `S`. Для отдельной базы укажите DSN с ролью `state`, для установки
с одной базой — DSN `standalone`. Мигратор создаёт схему заранее. Scanner
проверяет версию и роль до обращения к ноде. Параметры Kvrocks удалены.

## 1. Подготовить окружение

1. Выберите высоту `S`, для которой нода хранит состояния всех шардов.
   Убедитесь, что `--state-ttl` покрывает весь проход и возможные перезапуски.
   На mainnet обход может занять много часов.
2. Подготовьте новую базу 1.4 и остановите процессы, изменяющие её state.
   При повторном запуске используйте те же базу и снимок. Для загрузки
   в другую базу нужен отдельный каталог контрольных точек.
3. На [хосте ноды](../standard-deployment.md#prepare-ton-node-host) проверьте
   доступ пользователя `validator` к TON DB и PostgreSQL. В его shell задайте
   `S` и `STATE_PG`. Для `standalone` укажите в `STATE_PG` основной DSN.

## 2. Запустить scanner

```bash
export PGPASSFILE=/etc/ton-indexer/pgpass
ulimit -n 1000000
mkdir -p "/tmp/ton-smc-scanner/$S"

/usr/local/bin/ton-smc-scanner \
  --db /var/ton-work/db \
  --working-dir "/tmp/ton-smc-scanner/$S" \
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
  Отсутствующие в снимке аккаунты пропускаются. Контрольные точки полного
  обхода в этом режиме не используются.

## 3. Проверить результат

Дождитесь кода выхода `0` и сообщения `State scan finished successfully`.
Сверьте список завершённых шардов с составом снимка. Для свежей базы
проверьте высоту и наличие кода у аккаунтов с `code_hash`.

```sql
SELECT min(source_mc_seqno), max(source_mc_seqno), count(*)
FROM latest_account_states;

SELECT count(*) AS missing_codes
FROM latest_account_states s LEFT JOIN account_codes c USING (code_hash)
WHERE s.code_hash IS NOT NULL AND c.code_hash IS NULL;

SELECT count(*) AS method_dictionaries FROM contract_methods;
```

Обе высоты должны равняться `S`, а число пропущенных кодов — нулю.
Если загрузка прервалась, сохраните базу и каталог контрольных точек,
устраните причину и повторите команду с прежними параметрами. При повторе
диапазона scanner может обновить строки на той же высоте. Строки с более
новым `source_mc_seqno` защищены от перезаписи старым снимком.

## 4. Восстановить авторов DNS-записей

При наличии архива [восстановите авторов](dns-self-assigned.md)
по истории до `S` включительно. Без архива авторы прежних записей
неизвестны. Отметьте это ограничение в результатах проверки снимка.

Scanner и утилиты подготовки данных оставляют прогресс истории и
`_ton_state_watermark` без изменений. Полноту снимка и готовность к
публикации проверяют отдельно.

## 5. Подготовить справочники перед переключением API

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
через окружение и номер базы через `-source-db`. Утилита читает только
ключи `ton-index:v1:address_metadata:*:payload`. Импорт сохраняет поля
по ключу `(address,type)`, включая сроки действия и `reindex_allowed`
(по умолчанию `true`, если поле отсутствует). Более свежие строки по
`updated_at` сохраняются. При ошибке все изменения импорта откатываются.

Сверьте число прочитанных и применённых записей в логе и выборку в
целевой базе. Для Kvrocks возможны повторы ключей при `SCAN`.

```sql
SELECT count(*) FROM marketplace_names;
SELECT type, count(*), count(*) FILTER (WHERE NOT reindex_allowed), max(updated_at)
FROM address_metadata GROUP BY type ORDER BY type;
```
