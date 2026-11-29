# Практическая №2, вариант 1

Малыгин Степан Михайлович.

[Отчёт](отчет.md) · [Схема](architecture.png) · [Исходник draw.io](architecture.drawio)

## Запуск

Нужны запущенный Docker с Compose и Python 3. Для новой копии проекта подготовь локальный файл настроек:

```bash
test -f .env || cp .env.example .env
```

Заполни две строки в `.env` своими паролями. Для S3 используй пароль длиной от 12 символов. Файл `.env` остаётся на компьютере и исключён из Git.

Затем из папки проекта:

```bash
docker compose up -d --build
python3 register.py
docker compose exec -T worker python query.py --current
```

Если обработчик ещё запускается, повтори последнюю команду через несколько секунд. Когда появились исходные записи Анны и Бориса, можно запустить пример:

```bash
docker compose exec -T postgres psql -U student -d app -v ON_ERROR_STOP=1 < demo.sql
```

Через несколько секунд посмотреть историю и текущее состояние:

```bash
docker compose exec -T worker python query.py
docker compose exec -T worker python query.py --current
```

Должно получиться пять версий и две текущие записи. Запрос на дату:

```bash
docker compose exec -T worker python query.py --at "2026-11-28T11:08:53.028913Z"
```

В команде стоит время из приложенной проверки. Для своего запуска возьми нужный момент из вывода `query.py`.

В `results/` лежат результаты предыдущей проверки этой схемы обработки. Пример `demo.sql` выполняется один раз на исходных данных. Если стенд уже запускался, для нового опыта нужно сначала удалить его данные:

```bash
docker compose down -v
```

Эта команда удаляет данные учебного проекта. Для обычной остановки с сохранением данных используй `docker compose stop`.

S3-консоль: [localhost:19001](http://localhost:19001), логин `student`, пароль из строки `S3_PASSWORD` в локальном `.env`.
