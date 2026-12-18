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

## 4. Границы готовности

Scanner оставляет прогресс истории и `_ton_state_watermark` без изменений.
Перед публикацией снимка нужны проверка полноты и подготовка зависимых
данных, включая авторов DNS-записей. На этапе 5.1 автоматическая
инициализация watermark и запуск live со state ещё не реализованы.
