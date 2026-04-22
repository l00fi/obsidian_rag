# Lightweight Hadoop/Hive/PySpark RAG Lab

Лёгкий стенд для ноутбука, где DE-часть уже production-like, а ML-часть можно развивать отдельно.

## Что внутри

- `HDFS` (NameNode + DataNode): хранение parquet-слоёв (`bronze/silver`).
- `Hive Metastore + HiveServer2`: SQL-метаданные и доступ к таблицам.
- `Spark 3.5` (PySpark): ETL/ingestion job.
- `MinIO` (S3-совместимое хранилище): эмуляция object storage для raw/staging.
- `Qdrant`: векторная база для RAG retrieval.

## Архитектура (production-like DE)

1. Новые документы попадают в `data/raw/docs/*.txt` (локально).
2. Entry-point `jobs/ingest_docs.py` запускает DE-пайплайн `jobs/de_pipeline.py`.
3. Валидирует DQ (empty/too_short/too_long), невалидные записи уходят в quarantine.
4. Считает инкремент по `doc_signature` через `rag.processed_doc_manifest` (идемпотентный повторный запуск).
5. Ведёт `doc_registry`: фиксирует `upsert/delete` события и актуальное состояние по `source_path`.
6. Обрабатывает update/delete: удаляет старые чанки документа из Qdrant перед upsert.
7. Пишет новые документы в `bronze`, чанки в `silver`.
8. Ведёт observability: `run_audit`, `run_steps`, `dq_metrics`, `checkpoints`.

## Быстрый старт

1) Подготовить env:

```bash
cp .env.example .env
```

2) Поднять инфраструктуру:

```bash
docker compose up -d
```

3) Проверить сервисы:

- HDFS UI: [http://localhost:9870](http://localhost:9870)
- Spark UI: [http://localhost:8080](http://localhost:8080)
- MinIO Console: [http://localhost:9001](http://localhost:9001) (`minio / minio123`)
- Qdrant: [http://localhost:6333](http://localhost:6333)

4) Запустить ingestion job:

```bash
docker exec -it spark bash -lc "/opt/spark/bin/spark-submit /opt/spark/jobs/ingest_docs.py"
```

Инфраструктурные параметры берутся из `.env`, а DE policy controls — из `jobs/de_policy_config.json`.

5) Проверить, что таблицы доступны через Spark SQL (Hive metastore):

```bash
docker exec -it spark bash -lc "/opt/spark/bin/spark-sql -e \"SHOW DATABASES; SHOW TABLES IN rag; SELECT COUNT(*) FROM rag.silver_chunks;\""
```

6) Проверить run audit и DQ-метрики:

```bash
docker exec -it spark bash -lc "/opt/spark/bin/spark-sql -e \"SELECT run_id,status,raw_docs_seen,new_docs,chunks_loaded FROM rag.pipeline_run_audit ORDER BY finished_at DESC LIMIT 10; SELECT run_id,metric_name,metric_value FROM rag.pipeline_dq_metrics ORDER BY measured_at DESC LIMIT 20;\""
```

7) Проверить operational таблицы (production-like):

```bash
docker exec -it spark bash -lc "/opt/spark/bin/spark-sql -e \"SELECT source_path,is_active,event_type,changed_at FROM rag.doc_registry ORDER BY changed_at DESC LIMIT 20; SELECT run_id,step_name,status,started_at,finished_at FROM rag.pipeline_run_steps ORDER BY finished_at DESC LIMIT 30; SELECT checkpoint_name,checkpoint_value,updated_at FROM rag.pipeline_checkpoints ORDER BY updated_at DESC LIMIT 10;\""
```

## Полезные сценарии практики

- **Инкрементальная загрузка:** добавляй новые `.txt` в `data/raw/docs` и повторяй job.
- **Update/Delete semantics:** измени текст существующего `.txt` или удали файл и проверь `doc_registry` + изменения в Qdrant.
- **Схема/партиционирование:** добавь поля (`doc_type`, `dt`) и сделай partitioned table.
- **Data quality:** проверь пустые документы, дубликаты, длину чанков.
- **Оркестрация:** добавь запуск через cron/Airflow (позже, когда нужен следующий уровень).
- **Обогащение embedding:** замени `deterministic_vector` на локальную модель (`sentence-transformers`) при наличии ресурсов.

## Ограничения этого стенда

- Не для нагрузки/HA/безопасности production.
- Hive + HDFS здесь в single-node стиле.
- Векторизация intentionally упрощена для скорости и минимальных требований к ноутбуку.

## Структура

- `docker-compose.yml` — вся инфраструктура.
- `jobs/ingest_docs.py` — совместимый entry-point, просто запускает DE-пайплайн.
- `jobs/de_pipeline.py` — DE-оркестрация: DQ/quarantine, incremental manifest, delete/update semantics, audit.
- `jobs/rag_text_processor.py` — ML/RAG модуль: chunking, векторизация, Qdrant upsert/delete.
- `jobs/de_policy_config.json` — отдельный конфиг DE policy controls (DQ пороги, chunking, retries).
- `data/raw/docs/*.txt` — входные документы.

## Для ML-инженера

Практическое руководство по доработке RAG-части: `docs/ML_ENGINEER_GUIDE.md`.
