# План реализации AvitoNotificator

Начни с [P01 — регистрация поиска и первый обход](parser/issues/01-register-search.md). Порядок внутри этапов учитывает непосредственные зависимости. Номер отражает идентификатор задачи, порядок чтения задают строки таблиц. Статус, решения, команды и результаты проверок хранятся в самом тикете.

Границы сервисов определены в [ADR 0001](../docs/adr/0001-parser-and-subscription.md), пользовательские сценарии — в [описании поведения](../docs/behavior.md), форматы и гарантии доставки — в [контракте Kafka](../docs/kafka-contract.md).

## 1. Поиск объявлений — parser

Тестовый клиент Kafka подаёт команды и читает события вместо subscription. Для обходов используется имитация постраничного источника. P01 и P08 можно начинать независимо.

| Тикет | Результат | Нужны |
| --- | --- | --- |
| [P01](parser/issues/01-register-search.md) | Зарегистрировать поиск и запланировать первый обход | — |
| [P08](parser/issues/08-source-fixture.md) | Сымитировать постраничный источник объявлений | — |
| [P04](parser/issues/04-stop-and-restart-search.md) | Остановить поиск и подготовить повторный старт | P01 |
| [P09](parser/issues/09-save-scan-progress.md) | Сохранить версии обхода и безопасно продвинуть курсор | P04 |
| [P02](parser/issues/02-publish-initial-snapshot.md) | Прочитать первый снимок и передать его версии на публикацию | P08, P09 |
| [P03](parser/issues/03-publish-price-changes.md) | Прочитать изменения после последнего завершённого обхода | P08, P09 |
| [P07](parser/issues/07-schedule-scans.md) | Запускать обходы по расписанию без наложения | P04 |
| [P05](parser/issues/05-consume-commands.md) | Последовательно принимать команды темы из Kafka | P01, P04 |
| [P06](parser/issues/06-publish-event-outbox.md) | Доставить сохранённые события parser в Kafka | P01, P09 |
| [P10](parser/issues/10-run-parser.md) | Собрать и запустить автономный parser | P02, P03, P05, P06, P07 |

## 2. Подписки и Telegram — subscription

Для автономной проверки тестовый клиент Kafka читает команды и подаёт события вместо parser. Telegram заменяет имитация Bot API. Начать S01, S07 или S11 можно до завершения этапа parser.

| Тикет | Результат | Нужны |
| --- | --- | --- |
| [S01](subscription/issues/01-first-subscription.md) | Сохранить первую подписку и команду запуска | — |
| [S02](subscription/issues/02-shared-topic-and-limit.md) | Объединить подписки на тему и обновлять лимит | S01 |
| [S03](subscription/issues/03-list-remove-and-resubscribe.md) | Удалить выбранную подписку и остановить последний поиск | S02 |
| [S06](subscription/issues/06-list-subscriptions.md) | Прочитать список подписок пользователя | S02 |
| [S07](subscription/issues/07-telegram-commands.md) | Принять подписку, показать список и обработать кнопку в Telegram | — |
| [S10](subscription/issues/10-publish-command-outbox.md) | Доставить команды темы из outbox в порядке записи | S03 |
| [S08](subscription/issues/08-apply-registration.md) | Подтвердить текущий запуск и поставить «Слежу» в очередь | S03 |
| [S04](subscription/issues/04-notify-about-listings.md) | Поставить версию объявления в очередь подходящих подписок | S02 |
| [S09](subscription/issues/09-consume-events.md) | Принять события parser и подтвердить Kafka после записи | S08, S04 |
| [S05](subscription/issues/05-recheck-and-retry-sending.md) | Проверить подписку перед отправкой и повторить при сбое | S08, S04 |
| [S11](subscription/issues/11-send-telegram-messages.md) | Отправить цену, ссылку и статус через Telegram Bot API | — |
| [S12](subscription/issues/12-run-subscription.md) | Запустить автономный сервис subscription | S06, S07, S09, S10, S05, S11 |

## 3. Сквозные проверки двух сервисов

E01 собирает общий стенд. Остальные сценарии используют его независимо друг от друга.

| Тикет | Результат | Нужны |
| --- | --- | --- |
| [E01](avito-notificator/issues/01-integrate-services.md) | Проверить путь от Telegram-подписки до уведомления | P10, S12 |
| [E02](avito-notificator/issues/02-delayed-events.md) | Проверить удаление, переподписку и запоздалые события | E01, P04, S03, S08, S04 |
| [E03](avito-notificator/issues/03-recover-after-failure.md) | Проверить восстановление команд и версий после сбоев | E01, P02, P03, P06, S10, S04 |
| [E04](avito-notificator/issues/04-recheck-before-delivery.md) | Проверить актуальность подписки и повтор отправки в Telegram | E01, S03, S05, S11 |
