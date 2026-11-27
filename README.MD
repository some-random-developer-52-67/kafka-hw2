# HW2. Очередь событий на Kafka

Три продюсера пишут в `events`. У топика три партиции, поэтому все три консьюмера группы `events-processor` могут одновременно писать в PostgreSQL.

## Запуск

Нужны JDK 25, Maven, Docker Compose, Python 3, `jq` и `uuidgen`. Из корня проекта:

```sh
mvn -B -ntp clean package
run_id=$(uuidgen)
export RUN_FILE="${TMPDIR:-/tmp}/kafka-$run_id.json"
jq --arg id "$run_id" '.run_id = $id' runs/example-run.json > "$RUN_FILE"
export KEY_MODE=user_id EVENTS_PER_SECOND=20 PROCESSING_DELAY_MS=10
docker compose up -d --build
docker compose ps -a -q producer-1 producer-2 producer-3 | xargs docker wait
./verify "$RUN_FILE"
```

В контрольном прогоне у шести пользователей по 51 событию. Ожидаемый итог — 300 строк в PostgreSQL, 6 в `events.dlt`, код 0. Для следующего запуска создайте файл с новым `run_id`. Нагрузку задаёт `users[].event_count` в этом файле, а ключ и темп продюсера — `KEY_MODE` и `EVENTS_PER_SECOND` перед `docker compose up`.

## Модель события и обработка

У события есть UUID `event_id`, идентификатор прогона `run_id`, пользователь `user_id`, номер `seq` с 1, время `produced_at` и произвольный JSON `payload`. Поле `type` принимает `page_view`, `add_to_cart` или `purchase`. За каждого пользователя отвечает один продюсер. Генератор помечает каждый 50-й `seq` этого пользователя как poison. В серии короче 50 событий poison нет.

Новая группа читает с `earliest`, чтобы обработать события, опубликованные до её старта. Консьюмер подтверждает позицию после COMMIT в PostgreSQL. При повторе `event_id` в той же транзакции растёт только счётчик дублей. После трёх ошибок обработки poison консьюмер отправляет исходную запись в `events.dlt` и подтверждает позицию после ACK от DLT.
