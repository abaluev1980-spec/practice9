# Результаты экспериментов

Стенд: Docker Compose, Prefect, PostgreSQL, Gotify. Дата: 2026-12-03.

Проверки выполнялись через deployment `music-daily/daily`. Доставка подтверждалась чтением сообщения из API Gotify.

| Проверка | Ожидание | Получено | Итог |
|---|---|---|---|
| Расписание | Активный cron 03:00 Asia/Yekaterinburg | [{'active': True, 'schedule': {'cron': '0 3 * * *', 'timezone': 'Asia/Yekaterinburg', 'day_or': True}}] | PASS |
| Успешный прогон | 6 задач завершены; данные опубликованы | {'listens': 2349, 'artists': 400, 'recommendations': 1900, 'quarantine': 0}; run_id: `1dee3cfe-f966-4f1f-9bd4-02280ccea38d` | PASS |
| Повторный запуск | Количество и SHA256 бизнес-данных не изменились | {'counts': {'listens': 2349, 'artists': 400, 'recommendations': 1900, 'quarantine': 0}, 'sha256': 'bece1eb5d57baad7b4c9813eb80a54f8ec75eb8327080899130bcba00a4a0121'}; run_id: `eb0aa9bf-f823-4e95-b88f-8a946cd37871` | PASS |
| Удалено поле plays | FAILED, 1 попыток, доставленный алерт, прежние данные сохранены | FAILED; clean: 1 попыток; Gotify=True; данные сохранены=True; 258.9 с; SchemaError: events[0]: отсутствуют поля ['plays']; лишние поля []; run_id: `5256f3c8-2968-4ddd-aaf8-e2500812e191` | PASS |
| Число заменено строкой | FAILED, 1 попыток, доставленный алерт, прежние данные сохранены | FAILED; clean: 1 попыток; Gotify=True; данные сохранены=True; 249.1 с; SchemaError: events[0].plays: ожидался int, получен str; run_id: `da9a00ea-3304-409b-bd0b-a40d5b683ceb` | PASS |
| HTTP timeout = 1 с | FAILED, 4 попыток, доставленный алерт, прежние данные сохранены | FAILED; collect: 4 попыток; Gotify=True; данные сохранены=True; 165.9 с; SourceUnavailable: Сетевой сбой источника: ReadTimeout; run_id: `8b7303c9-36c7-407b-b18f-ff7ae34d7416` | PASS |
| Источник недоступен | FAILED, 4 попыток, доставленный алерт, прежние данные сохранены | FAILED; collect: 4 попыток; Gotify=True; данные сохранены=True; 199.5 с; SourceUnavailable: Сетевой сбой источника: ConnectError; run_id: `ae830354-fc88-4ffa-9abc-f0a7ea6e4746` | PASS |
| Пустой массив данных | EMPTY, 1 попыток, доставленный алерт, прежние данные сохранены | EMPTY; clean: 1 попыток; Gotify=True; данные сохранены=True; 193.7 с; EmptyInput: EMPTY_INPUT: источник вернул пустой результат; run_id: `c32bda1a-13c8-4802-adfd-f1b1298a2d64` | PASS |
| Пустой файл | EMPTY, 1 попыток, доставленный алерт, прежние данные сохранены | EMPTY; collect: 1 попыток; Gotify=True; данные сохранены=True; 132.1 с; EmptyInput: EMPTY_INPUT: получен пустой файл; run_id: `aac005bc-402d-41d0-91ea-b9c82b9bf8b9` | PASS |
| Смесь данных и дубли | 2357 = 2349 корректных + 6 в карантине + 2 дубля | rows_in=2357; rows_out=2349; quarantine=6; duplicates=2; run_id: `d1e893de-822a-46a0-8cc2-b1126324017d` | PASS |
| Восстановление источника | Две ошибки HTTP 503; третья попытка успешна; алерт не отправляется | attempts=3, statuses=['FAILED', 'FAILED', 'SUCCESS'], alert=False; run_id: `1f5a34e6-2aab-4c86-84ca-067e0539f73c` | PASS |
| Откат транзакции | После DELETE и ошибочного INSERT сохранены прежние данные | CheckViolation, сравнение полного SHA256 | PASS |
| Запуск планировщиком | Автоматический запуск по временному расписанию; ежедневный cron сохранён | auto_scheduled=True; state=Completed; schedules=1; run_id: `01a23b11-78e9-7159-a009-6441b7fb5480` | PASS |
