import argparse
import json
from datetime import datetime

from scd import as_of
from storage import catalog


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--current", action="store_true")
    parser.add_argument("--at", help="Момент ISO 8601 с часовым поясом")
    parser.add_argument("--raw", action="store_true")
    args = parser.parse_args()
    name = "lab.cdc_events" if args.raw else "lab.accounts_scd2"
    rows = catalog().load_table(name).scan().to_arrow().to_pylist()
    rows.sort(key=lambda r: (r["account_id"], r.get("valid_from", r.get("event_time"))))
    if args.current:
        rows = [r for r in rows if r["is_current"]]
    if args.at:
        moment = datetime.fromisoformat(args.at.replace("Z", "+00:00"))
        if moment.tzinfo is None:
            parser.error("Укажи часовой пояс: например, +03:00 или Z")
        rows = as_of(rows, moment)
    print(json.dumps(rows, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
