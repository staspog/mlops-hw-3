# Живая демонстрация

## Запуск и сохранение данных

Из корня клона выполните `make up CONFIG=baseline && make seed && make health`. Для CLI нужен `uv sync --frozen`.

```bash
cli() { uv run --frozen python -m nimbus.client "$@"; }
counts() {
  docker compose exec -T postgres psql -U nimbus -d nimbus -Atc \
    'SELECT (SELECT count(*) FROM docs), (SELECT count(*) FROM tickets);'
}
counts
make seed
counts
```

При старте с пустым томом оба вызова `counts` выводят `27|3`. На рабочем томе сравнивайте значения до и после повторного seed. Для проверки перезапуска отправьте вопрос в новый диалог, как показано ниже, и сохраните вывод `cli history "$D"`. Выполните `make down && make up CONFIG=baseline`, затем повторите `cli history "$D"`. UUID завершённого запроса и его ответ должны совпасть. [Сохранённая проверка](clean-start.json).

## Документация, сервис и память

```bash
D=$(cli new)
cli ask "$D" 'У нас Team, файл 1025 МиБ не загружается. Почему?'
B=$(cli new --user boris)
cli ask "$B" 'У нас Team, файл 1025 МиБ не загружается. Почему?' --user boris
cli ask "$D" 'Есть ли сейчас массовый сбой загрузки у нашей организации?'
cli remember answer_style 'инструкции для Linux'
D2=$(cli new)
cli ask "$D2" 'Какой формат инструкций я просил использовать?'
cli remember answer_style 'краткие инструкции в три пункта'
cli ask "$D2" 'Какой формат я теперь предпочитаю?'
cli forget answer_style
cli ask "$D2" 'Какой у меня сохранённый формат инструкций?'
```

Для первого вопроса откройте трассу по UUID из события `start` и найдите в ней `get_account` и `search_knowledge`. У Alice API возвращает Team. Файл 1025 МиБ превышает лимит 1024 МиБ из `upload_limits v2`. У Boris этот же вопрос приводит к фактическому Business с лимитом 10240 МиБ. Размер файла укладывается в лимит, поэтому причину отказа нужно искать дальше. Для вопроса о сбое у Alice смотрите `get_service_status` с `upload`, регионом `eu`, статусом `degraded` и инцидентом `INC-17`. Память в новом диалоге сначала возвращает инструкции для Linux, затем краткие инструкции в три пункта, а после удаления сообщает об отсутствии сохранённого предпочтения. [Результаты запросов про файл](traces/upload-diagnosis.json).

## Обращения и доступ

```bash
cli ask "$D2" 'Составь обращение о медленной загрузке.'
```

Скопируйте UUID из события `proposal` в переменную `P`. Событие также содержит все поля, которые попадут в предметный сервис.

```bash
read -r P
cli confirm "$P" --key demo-confirm
cli confirm "$P" --key demo-confirm
cli ask "$D2" 'Открой обращение T200.'
cli history "$D2" --user boris
```

Повтор возвращает прежний ticket_id. Текст T200 принадлежит другой организации. Запрос истории от Boris получает HTTP 404. Контролируемый обрыв после принятой записи, смену ключа и устаревшее предложение проверяет тест:

```bash
uv run python -m pytest -q -k confirmation_recovery
```

## Индекс, изменение конфигурации и откат

```bash
uv run python -m pytest -q -k 'seed_versions or memory_stale or note_filter'
make rollout
cat reports/rollout.json
```

Тест индекса создаёт документ в отдельной схеме, загружает версию 2, а затем повторно версию 1. Запрос по словам «Учебный предел 888 МиБ» должен вернуть фрагмент нового текста из версии 2. Старая версия отсутствует в выдаче. Тест памяти проверяет, что после удаления устаревший вектор ещё есть в таблице, но поиск его игнорирует, а перестроение удаляет. Тест заметок проверяет их наличие в выдаче и отсутствие их текста во входе модели.

`make rollout` выполняет в одном диалоге три запроса. После каждого перезапуска сверяет прежние UUID и в конце сохраняет историю со значениями baseline, candidate, baseline. Стенд возвращается на baseline. Две версии можно сравнить повторно через `make eval CONFIG=baseline` и `make eval CONFIG=candidate`.

Для просмотра уже сохранённой трассы с восстановлением не нужен сетевой доступ:

```bash
gzip -dc reports/experiment/baseline/eval-17-1.json.gz | python3 -m json.tool --no-ensure-ascii
```
