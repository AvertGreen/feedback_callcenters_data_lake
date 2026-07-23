# Feedback Call Centers — data lake export

Регулярная выгрузка обращений (Feedback / Call Centers) из Hadoop data lake
(`resultsmanagement.feedback_*`) через **Apache Zeppelin** (Hive SQL / PySpark Cubespark).

> Локальная среда — только разработка. Доступа к БД нет. Исполнение — в проде.

## Результат

- **Parquet** (основной формат)
- опционально **CSV** (`sep=';`, UTF-8; BOM/`utf-8-sig` — отдельный шаг в ноутбуке)

Состав колонок: [docs/export_columns.md](docs/export_columns.md)  
Маппинг на таблицы: [config/column_mapping.yaml](config/column_mapping.yaml)

## Источники (Hive)

Схема: `resultsmanagement`

| Таблица | Назначение |
|--------|------------|
| `feedback_Tickets` | тикеты |
| `feedback_CallCenters` | площадки КЦ |
| `feedback_ContactTitles` | должности врачей |
| `feedback_CorrectActionStatuses` | статусы состояния |
| `feedback_CorrectActionTypes` | типы процессов / обращений |
| `feedback_Doctors` | врачи |
| `feedback_Employees` | сотрудники |
| `feedback_Origins` | каналы создания |
| `feedback_ProblemSources` | источники проблемы |
| `feedback_SpecialMarks` | теги |
| `feedback_Statuses` | статусы |
| `feedback_Subjects` | тематики |
| `feedback_Subtopics` | подтематики |
| `feedback_TicketDecisions` | решения |
| `feedback_TicketProblemSources` | источники проблемы в тикете |
| `feedback_TicketRepeatReasons` | причины повторного обращения |
| `feedback_TicketResponseTypes` | способы ответа |
| `feedback_TicketsContactOffices` | офисы |
| `feedback_TicketsEmployees` | сотрудники тикета |
| `feedback_TicketSpecialMarks` | теги тикета |
| `feedback_TicketsProducts` | продукты |
| `feedback_TicketSubtopics` | подтематики тикета |

Партиции: `part_end_month` (актуальная — `9999-12`, как в Hue).

## Структура репозитория

```
config/           # settings + column mapping
sql/              # DESCRIBE, примеры, полный SELECT витрины
src/feedback_export/  # PySpark-пакет для Cubespark / %pyspark
notebooks/        # Zeppelin note (JSON) — основной пайплайн
scripts/          # подсказки по деплою
docs/             # описание колонок
```

## Быстрый старт (прод)

1. Задеплоить репозиторий на edge / PYTHONPATH кластера (`scripts/deploy_hint.sh`).
2. В Zeppelin: **Import note** → `notebooks/feedback_callcenters_export.json`.
3. Параграф **Discovery** — сверить `DESCRIBE` с `config/column_mapping.yaml`, поправить SQL/пакет.
4. **Config** — период, `OUTPUT_BASE`.
5. **Export inline SQL** или **Export package** — запись в HDFS.
6. Включить cron ноутбука (например `0 6 1 * *` — 1-е число месяца).

### Пример фильтра партиций (Hue)

```sql
SELECT * FROM `resultsmanagement`.`feedback_callcenters`
WHERE (`part_end_month`='9999-12')
   OR (`part_end_month`='2025-05')
   OR (`part_end_month`='2023-05')
LIMIT 100;
```

### Выход

```
/user/data/feedback_callcenters/exports/dt=YYYY-MM-DD/parquet/
/user/data/feedback_callcenters/exports/dt=YYYY-MM-DD/csv/
```

## Важно

Имена технических колонок в SQL/пакете — **рабочие гипотезы** (PascalCase реплики).  
До первой боевой выгрузки обязателен прогон Discovery и сверка с эталоном из сырой БД.
