# NimbusDesk

Потоковый агент поддержки с LangChain, LangGraph и GigaChat. Поиск и память работают в PostgreSQL с pgvector. Тарифы, региональные сбои и обращения обслуживает отдельный HTTP-сервис. [Условие](ASSIGNMENT.md) · [Отчёт](reports/REPORT.md) · [Демонстрация](reports/DEMO.md).

## Запуск

Нужны Docker с Compose v2 или новее, GNU Make, Python 3.11+ и uv. На хосте должны быть свободны порты 8800, 8802 и 55432. Выполните в корне клона:

```bash
read -rs API_KEY
export API_KEY
make up
make seed
make health
uv sync --frozen
```

Первая команда читает ключ Cloud.ru из терминала без эха. Вставьте ключ и нажмите Enter. При первом запуске `tools/env.py` создаёт локальный `.env` с правами 0600, паролем БД, токенами четырёх пользователей и паролем просмотра трасс. Если запускали тесты раньше, укажите ключ в существующем `.env` или экспортируйте `API_KEY` перед запуском. Рабочая модель — `GigaChat/GigaChat-4-708B-A41`, шлюз — `https://foundation-models.api.cloud.ru/v1`. Ключ передаётся адаптеру `langchain-gigachat` через `access_token`. Локальный GPU не нужен.

API и Swagger доступны по адресу http://127.0.0.1:8800/docs. Просмотр трасс — http://127.0.0.1:8802, имя для HTTP Basic — `admin`, пароль — значение `TRACE_TOKEN` из локального `.env`. В просмотрщике выберите UUID запроса. Инструменты доступны внутри сети Compose. Стенд рассчитан на один процесс чата с четырьмя параллельными генерациями.

## Команды

```bash
make up                         # собрать и запустить
make seed                       # загрузить корпус и начальное состояние
make health                     # БД, pgvector, сервис, просмотрщик, каталог LLM
make test                       # Ruff, строгий Pyright, фикстуры, тесты без ключа LLM
make eval CONFIG=baseline
make eval CONFIG=candidate
make load CONFIG=baseline CONCURRENCY=1
make load CONFIG=baseline CONCURRENCY=4
make load CONFIG=baseline CONCURRENCY=8
make rollout                    # три реальных запроса с переключением и откатом
make down                       # остановить стенд
```

Для нагрузки запустите соответствующую версию через `make up CONFIG=candidate` или `make up CONFIG=baseline`. Флаг `--wait` дожидается готовности чата. У `make eval` отдельные тестовые схемы PostgreSQL, на каждую попытку загружаются исходные данные. Результаты пишутся в `reports/runs/<дата-время>/<конфигурация>`; `OUT=путь` задаёт каталог явно. Команды оценки и нагрузки используют реальную модель. Проверка каталога в `make health` проверяет авторизацию и наличие модели. Контракт генерации проверяют запросом из CLI.

`make down` сохраняет том базы. **`make clean` удаляет том проекта nimbus-hw3 вместе с диалогами, памятью, заявками и трассами.** Файлы в репозитории и локальный `.env` сохраняются.

## CLI и HTTP

```bash
D=$(uv run python -m nimbus.client new)
uv run python -m nimbus.client ask "$D" 'Можно ли загрузить один файл 1025 МиБ на Team?'
uv run python -m nimbus.client history "$D"
uv run python -m nimbus.client remember answer_style 'инструкции для Linux'
uv run python -m nimbus.client forget answer_style
```

По умолчанию CLI использует Alice. Доступны `--user anton`, `--user boris`, `--user olga`. Запросы передают `Authorization: Bearer <токен>`; сервер сопоставляет токен с пользователем, организацией и ролью. Olga — оператор Aurora. Свои диалоги у всех ролей приватны.

`POST /dialogs/{id}/messages` принимает `{"text":"…","idempotency_key":"…"}` и возвращает SSE. Событие `start` содержит UUID запроса, `text` — фрагмент ответа. `proposal` содержит ID и точный текст проекта. `end` содержит состояние и причину остановки. Статус можно получить через `GET /requests/{id}`. Пока в диалоге идёт генерация, второе сообщение получит HTTP 409. В других диалогах запросы выполняются параллельно.

Для повтора используйте тот же `--key`. Завершённый запрос воспроизводит сохранённый ответ. Другое содержимое либо другой диалог с этим ключом, выполняющийся запрос и повтор оборванной генерации возвращают 409. Чтобы начать заново после ошибки, отправьте сообщение с новым ключом. В истории у незавершённой реплики поле `answer` пустое.

`PUT /memory/{key}` с `{"value":"…"}` создаёт или обновляет предпочтение пользователя. `DELETE /memory/{key}` удаляет его. Для подтверждения черновика выполните `uv run python -m nimbus.client confirm UUID_ПРЕДЛОЖЕНИЯ --key confirm-1`. После следующей завершённой реплики прежний неподтверждённый проект утрачивает силу.

## Код

- [Граф и инструменты](nimbus/agent.py) — загрузка контекста, план, вызовы LangChain tools, ответ.
- [API чата](nimbus/api.py) и [предметный сервис](nimbus/domain.py) — SSE, права, транзакции и подтверждение.
- [Поиск и индексация](nimbus/search.py), [схема](config/schema.sql), [конфигурации](config/agent.toml) и [подсказки](prompts).
- [Оценка](nimbus/eval.py), [проверка доказательств](nimbus/score.py), [нагрузка](nimbus/load.py) и [контрактные тесты](tests/test_contracts.py).

Результат допуска по приложенным измерениям воспроизводится командой `make release-check`. Для новой оценки сохраните смысловую разметку и пересчитайте JSON через `python -m nimbus.score`, как показано в отчёте.
