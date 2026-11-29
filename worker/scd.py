"""Правила SCD Type 2. Здесь нет подключения к Kafka или хранилищу."""

from datetime import datetime, timezone


def normalize(value, topic, partition, offset):
    # Kafka tombstone идёт после DELETE. Историю уже закрывает событие op=d.
    if value is None:
        return None
    if partition != 0:
        raise ValueError("Учебный алгоритм рассчитан на одну партицию")
    op = value["op"]
    if op not in {"r", "c", "u", "d"}:
        raise ValueError(f"Операция {op!r} не поддерживается")
    source = value["source"]
    row = value["before"] if op == "d" else value["after"]
    account_id = int(row["account_id"])
    if op == "r":
        # В этой работе используется один initial snapshot без повторного запуска.
        event_id = f"snapshot:{source['db']}:{source['table']}:{account_id}"
    else:
        # Повтор может прийти с новым offset. Узнаём его по исходной транзакции.
        tx = value.get("transaction")
        if not tx:
            raise ValueError("Нужен provide.transaction.metadata=true")
        event_id = f"cdc:{source['db']}:{tx['id']}:{tx['total_order']}"
    ts_us = source.get("ts_us")
    ts_ms = source.get("ts_ms") or value.get("ts_ms")
    if not ts_us and not ts_ms:
        raise ValueError("В CDC-событии нет времени изменения")
    event_time = datetime.fromtimestamp(
        ts_us / 1_000_000 if ts_us else ts_ms / 1000, tz=timezone.utc
    )
    return {
        "event_id": event_id,
        "topic": topic,
        "partition": partition,
        "kafka_offset": offset,
        "source_lsn": int(source["lsn"]) if source.get("lsn") is not None else None,
        "op": op,
        "account_id": account_id,
        "owner_name": row["owner_name"],
        "status": row["status"],
        "event_time": event_time,
    }


def build_scd(events):
    """Пересобираем маленькую витрину из Bronze, сохраняя порядок Kafka."""
    versions = []
    current = {}
    seen = set()
    for event in sorted(events, key=lambda x: (x["partition"], x["kafka_offset"])):
        if event["event_id"] in seen:
            continue
        seen.add(event["event_id"])
        key = event["account_id"]
        old = current.get(key)
        when = event["event_time"]
        if old and when < old["valid_from"]:
            raise ValueError("Время источника пошло назад; нужно разобрать событие")
        if event["op"] == "d":
            if old:
                old["valid_to"] = when
                old["is_current"] = False
                del current[key]
            continue
        if old and (old["owner_name"], old["status"]) == (
            event["owner_name"], event["status"]
        ):
            continue  # UPDATE без изменения отслеживаемых полей — не новая версия.
        if old:
            old["valid_to"] = when
            old["is_current"] = False
        new = {
            "version_id": event["event_id"],
            "account_id": key,
            "owner_name": event["owner_name"],
            "status": event["status"],
            "valid_from": when,
            "valid_to": None,
            "is_current": True,
        }
        versions.append(new)
        current[key] = new
    return versions


def as_of(rows, moment):
    # Интервал полуоткрытый: [valid_from, valid_to).
    return [r for r in rows if r["valid_from"] <= moment
            and (r["valid_to"] is None or moment < r["valid_to"])]
