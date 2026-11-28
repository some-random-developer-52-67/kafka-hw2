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

## 1. SIGKILL консьюмера

**Гипотеза.** Если убить один консьюмер, его партицию подхватит другой и продолжит с позиции, которую сохранила Kafka. Пропусков я не ожидаю, потому что консьюмер сначала записывает событие и только потом подтверждает оффсет. Дубль возможен, если консьюмер успел записать событие, но упал до подтверждения.

По 1201 событию на пользователя, 20 событий/с на продюсер. Под нагрузкой `docker compose kill -s SIGKILL consumer-1` остановил владельца `events-0`. Его последняя строка в PostgreSQL имела offset **18948**. Группа успела закоммитить следующую позицию **18949**, и с неё же начал `consumer-2`. Повторно читать последнее событие не пришлось. В итоге `verify` показал 0 пропусков и 0 отброшенных дублей.

![Передача events-0 и первая строка нового владельца](docs/screenshots/consumer-crash-handoff.png)

![verify после SIGKILL](docs/screenshots/consumer-crash-verify.png)

## 2. Остановка двух брокеров

**Гипотеза.** Если первый брокер был лидером партиции, его заменит другой. Двух реплик хватит для записи. После второй остановки ACK в events прекратятся, но консьюмеры ещё допишут в БД то, что успели получить.

По 3601 событию на пользователя, 110 событий/с на продюсер. После остановки `kafka-1` лидером `events-0` стал `kafka-2`. В ISR оставались две реплики — достаточно для `acks=all` при `min.insync.replicas=2`.

После остановки `kafka-2` продюсеры повторяли отправку. За **18,6 с** они получили **0 ACK в `events`**, а консьюмеры дописали в PostgreSQL **812 строк** из уже полученных событий. После возврата брокеров lag упал до нуля. По `verify` все события учтены: 21 174 в PostgreSQL и 432 в DLT.

![Лидеры, ISR, ACK и число строк на каждой стадии](docs/screenshots/broker-failure-stages.png)

![verify после восстановления брокеров](docs/screenshots/broker-failure-verify.png)

<details>
<summary>Как посчитать ACK за интервал второго отказа</summary>

Перед запуском нагрузки включите TRACE для трёх продюсеров:

```sh
export PRODUCER_LOGGING_JSON='{"logging":{"level":{"org.springframework.kafka.core.KafkaTemplate":"TRACE"}}}'
```

Под нагрузкой остановите первый брокер командой `docker compose stop -t 10 kafka-1`. После смены лидера выполните:

```sh
now() { python3 -c 'from datetime import datetime, timezone; print(datetime.now(timezone.utc).isoformat())'; }
docker compose stop -t 8 kafka-2
since=$(now)
sleep 15
until_time=$(now)
docker compose start kafka-1 kafka-2
docker compose logs --since "$since" --until "$until_time" producer-1 producer-2 producer-3 |
  awk -v id="runId=$run_id," 'index($0,id) && index($0,"Sent ok: ProducerRecord(topic=events,") {n++} END {print n+0}'
```

</details>

## 3. Порядок событий с ключом и без ключа

**Гипотеза.** ACK подтверждает запись в Kafka. С ключом user_id события одного пользователя попадут в одну партицию и порядок сохранится. Без ключа они могут попасть в разные, и в БД 42 запишется раньше 41.

В обоих прогонах — по 1201 событию на пользователя и 110 событий/с на продюсер. С `KEY_MODE=user_id` события пользователя попали в одну партицию: **0 нарушений порядка**. С `KEY_MODE=none` консьюмеры читали разные партиции параллельно: **3863 нарушения**. У пользователя 1 событие `seq=32` из `events-1` получило `write_order=9`, а `seq=9` из `events-2` — `write_order=10`.

![verify с ключом user_id](docs/screenshots/user-key-verify.png)

![verify без ключа и две соседние строки пользователя 1](docs/screenshots/no-key-verify.png)

## Модель события и обработка

У события есть UUID `event_id`, идентификатор прогона `run_id`, пользователь `user_id`, номер `seq` с 1, время `produced_at` и произвольный JSON `payload`. Поле `type` принимает `page_view`, `add_to_cart` или `purchase`. За каждого пользователя отвечает один продюсер. Генератор помечает каждый 50-й `seq` этого пользователя как poison. В серии короче 50 событий poison нет.

Новая группа читает с `earliest`, чтобы обработать события, опубликованные до её старта. Консьюмер подтверждает позицию после COMMIT в PostgreSQL. При повторе `event_id` в той же транзакции растёт только счётчик дублей. После трёх ошибок обработки poison консьюмер отправляет исходную запись в `events.dlt` и подтверждает позицию после ACK от DLT.
