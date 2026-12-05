# Корректировка дат кодов через True API

В `xtrek.create_emission_task_sample` реализована классическая тройка для
документа `CIS_INFORMATION_CHANGE`:

- создание задачи;
- подпись и отправка;
- получение статуса.

Один документ изменяет только один вид сведений: либо `productionDate`, либо
`expirationDate`. Для изменения обеих дат создаются две задачи и отправляются
два отдельных документа.

## Конфигурация storage

```json
{
  "cis-information-change-tasks": "s3://bucket/cisInformationChangeTasks",
  "cis-information-change-receipts": "s3://bucket/cisInformationChangeReceipts",
  "cis-information-changes": "s3://bucket/cisInformationChanges"
}
```

Поддерживаются и snake_case-имена этих трёх параметров.

## Базовая команда с универсальным источником

`SOURCE` может быть полным `s3://` URI или путём локального файла. Чтение
выполняется через `get_storage`. Поддерживаются:

- TXT: один полный код на строку;
- JSON-массив строк;
- JSON-объект с массивом `codes` или `sntins`;
- отчёт оборудования v1 с `readyBox[].productNumbersFull`;
- отчёт оборудования v2 с `readyPallet[].readyBox[].productNumbersFull`.

Полные коды маркировки из источника автоматически преобразуются в КИ:
криптохвост от первого GS-разделителя не передаётся в `CIS_INFORMATION_CHANGE`.

Изменение даты производства:

```bash
python -m xtrek.create_emission_task_sample \
  --create-cis-information-change s3://bucket/path/codes.json \
  --inn 7701234567 \
  --production-date 2026-08-01 \
  --group chemistry
```

Изменение даты окончания срока годности отдельным документом:

```bash
python -m xtrek.create_emission_task_sample \
  --create-cis-information-change /data/codes.txt \
  --inn 7701234567 \
  --expiration-date 2027-08-01 \
  --group chemistry
```

ID задачи формируется из имени источника и вида даты. Его можно переопределить
через `--cis-task-id`.

## Обёртки

По ID отчёта оборудования v1/v2 (путь строится относительно
`equipment-reports`, а коды извлекаются каноническим pallet-адаптером):

```bash
python -m xtrek.create_emission_task_sample \
  --create-cis-information-change-from-report REPORT_ID \
  --inn 7701234567 \
  --production-date 2026-08-01
```

По ID производственного задания из эмиссии:

```bash
python -m xtrek.create_emission_task_sample \
  --create-cis-information-change-from-emission PRODUCTION_ORDER_ID \
  --expiration-date 2027-08-01
```

Обёртка эмиссии получает `orderId` из `emission_receipts`, читает уже
выгруженный объект `kodes/<orderId>.json`, а при его отсутствии вызывает
существующий `get_emission_kodes`. ИНН берётся из
`PasportData.Manufacturer_inn`; его можно переопределить через `--inn`.

## Подпись, отправка и статус

```bash
python -m xtrek.create_emission_task_sample \
  --send-cis-information-change TASK_ID \
  --group chemistry

python -m xtrek.create_emission_task_sample \
  --cis-information-change-status TASK_ID \
  --group chemistry
```

На отправку формируется оболочка `MANUAL` с типом
`CIS_INFORMATION_CHANGE`. Повторная отправка защищена тем же атомарным lock и
чеком, что и другие True API-документы библиотеки.

Обработчик `xtrek.tasks` также принимает события создания/обновления JSON в
`cisInformationChangeTasks/`: имя файла без `.json` становится `TASK_ID` для
подписи и отправки. Событие из `cisInformationChangeReceipts/` запускает проверку
статуса; задача завершается успешно только при `CHECKED_OK`. Остальные статусы
остаются под управлением существующих повторных попыток Celery. Для этого
облачная функция должна направлять события обеих папок в очередь экземпляра.
При работе внутри общего префикса нужны согласованные пути S3 и
`event_key_prefix`, как описано в [README_TASKS.md](README_TASKS.md).

Способ подписи выбирается по `participantInn`: для ИНН из `signing.local_by_inn`
используется локальный сертификат, для остальных — хранилище подписи.
Настройка описана в [docs/sign.md](docs/sign.md#подпись-документов-обработчика-по-инн).

## Последовательная заявка бота: один запрос, один или несколько документов

Бот публикует **один неизменяемый манифест** после подтверждения пользователем.
Каждый элемент `documents` — это массив групп `codes` одного документа в обычном
формате xTrek. Порядок элементов — порядок отправки. Если нужны обе даты,
сначала указывайте производство, затем срок годности. Если нужна только одна
дата или только отдельные вложения SET, включайте только запрошенные изменения.
Пример структуры (код условный):

```json
{
  "version": 1,
  "requestId": "example-request",
  "reportId": "T-example",
  "participantInn": "7701234567",
  "documents": [
    [{"code":["010460000000000021AAA"], "productionDate":"2025-08-01"}],
    [{"code":["010460000000000021AAA"], "expirationDate":"2029-08-01"}]
  ]
}
```

```bash
python -m xtrek.cis_sequence --publish request.json
python -m xtrek.cis_sequence --status example-request
```

Первая команда только публикует заявку в `cisInformationChangeRequests/<requestId>.json`
рядом с настроенным префиксом заданий. Она не подписывает документы и не ждёт
ответа ЧЗ. Повтор с тем же ID и содержимым безопасен; изменённое содержимое с тем
же ID отклоняется. Вторая команда только читает статус. Python-эквивалент:
`Sequence(config).publish(plan)` и `Sequence(config).status(request_id)`.

Celery ставит заявки по паре **ИНН + отчёт** в очередь в порядке регистрации
воркером. Документ `seq-<requestId>-<номер с 1>` появляется в очереди на подпись
только после `CHECKED_OK` предыдущего. Основание — сохранённый статус документа:
номер документа сверяется с квитанцией, проверяются ИНН и тип. Значения дат
в карточках кодов не запрашиваются. В ожидании Celery планирует следующий
короткий вызов; другие отчёты могут обрабатываться независимо.

Финальный успех заявки — только `status: CHECKED_OK` после всех документов.
Поле `confirmed` содержит ID уже принятых документов по порядку. При
`CHECKED_NOT_OK` остаток заявки не отправляется. При конфликте квитанции или
неоднозначной отправке, которую штатная защита передала на сверку,
`manual_review` блокирует следующие заявки по тому же отчёту. Не удаляйте
состояние для разблокировки и не создавайте новый ID для повтора.

**Подключение.** Сначала обновить воркеры и S3-поллер (для облачных событий
добавить маршрут `cisInformationChangeRequests/`), проверить единые пути
хранилища и включённый `operation_state_path`. Сохранять манифест, задания,
квитанции, статусы, журнал `cisInformationChangeState/` и защиту отправки
между перезапусками. Затем переключить издателя **новых** заявок на манифест;
успех в чат сообщать по статусу всей заявки. Не отправлять ту же заявку также
через старый CLI и не переносить уже открытые заявки автоматически. Два старых
независимых файла в `cisInformationChangeTasks/` не образуют цепочку.

## Ограничения True API, учтённые локально

- коды внутри документа уникальны;
- не более 35 000 кодов;
- `participantInn` содержит 10 или 12 цифр;
- дата производства: от текущей даты минус 20 лет до текущей даты плюс 1 день;
- срок годности: от 01.01.1999 до 31.12.2099;
- смешивание `productionDate` и `expirationDate` в одном документе запрещено.

Дополнительные серверные ограничения (товарная группа, тип упаковки и статус
кода) проверяются True API. Согласно официальной документации дата
производства применима к `UNIT`/`BUNDLE` в статусе `APPLIED`/`INTRODUCED`, а
дата окончания срока годности — к допустимым товарным группам и `UNIT` в
статусе `APPLIED`/`INTRODUCED`.

Официальные источники:

- https://docs.crpt.ru/gismt/True_API/ — раздел 4.1.17;
- https://docs.crpt.ru/gismt/Корректировка_сведений_о_кодах/.
