"""Подключение Debezium после запуска Docker Compose."""
import json
from pathlib import Path
import subprocess
from urllib.request import Request, urlopen


def main():
    root = Path(__file__).resolve().parent
    config = json.loads((root / "config/connector.json").read_text())
    password = subprocess.check_output(
        ["docker", "compose", "exec", "-T", "postgres", "printenv", "POSTGRES_PASSWORD"],
        cwd=root, text=True,
    ).strip()
    if not password:
        raise RuntimeError("Пароль PostgreSQL не задан в .env")
    config["database.password"] = password
    request = Request(
        "http://localhost:18083/connectors/accounts/config",
        data=json.dumps(config).encode(),
        headers={"Content-Type": "application/json"}, method="PUT",
    )
    with urlopen(request, timeout=30):
        print("Debezium подключён")


if __name__ == "__main__":
    main()
