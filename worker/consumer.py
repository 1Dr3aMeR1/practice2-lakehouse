import json
import os
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from scd import normalize
from storage import apply_batch, prepare


def main():
    cat = prepare()
    # Если прежний запуск успел записать только Bronze, восстановим Silver.
    apply_batch(cat, [])
    for attempt in range(60):
        try:
            consumer = KafkaConsumer(
                os.getenv("KAFKA_TOPIC", "bank.public.accounts"),
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                group_id=os.getenv("KAFKA_GROUP", "accounts-scd2"),
                auto_offset_reset="earliest", enable_auto_commit=False,
                max_poll_records=100, max_poll_interval_ms=300000,
                value_deserializer=lambda value: json.loads(value) if value else None,
            )
            break
        except NoBrokersAvailable:
            if attempt == 59:
                raise
            time.sleep(2)
    print("Потребитель готов: CDC → Bronze → SCD Type 2", flush=True)
    try:
        while True:
            messages = consumer.poll(
                timeout_ms=int(float(os.getenv("BATCH_SECONDS", "3")) * 1000)
            )
            batch = [normalize(m.value, m.topic, m.partition, m.offset)
                     for records in messages.values() for m in records]
            if messages:
                new, total = apply_batch(cat, batch)
                # Подтверждаем чтение после сохранения событий и истории.
                consumer.commit()
                print(f"Микробатч: новых событий={new}, всего Bronze={total}", flush=True)
    finally:
        consumer.close(autocommit=False)


if __name__ == "__main__":
    main()
