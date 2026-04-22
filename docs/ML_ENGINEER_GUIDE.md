# ML Engineer Guide

Этот документ описывает, как использовать стенд для развития RAG-модели, не ломая DE-часть.

## 1) Что уже сделано DE-командой

- Инкрементальный ingestion и idempotency.
- DQ + quarantine.
- Manifest и registry (upsert/delete semantics).
- Audit/metrics/checkpoints для наблюдаемости.
- Подготовка `silver` слоя с чанками и запись в Qdrant.

ML-инженеру не нужно переписывать это: ваша зона в основном `jobs/rag_text_processor.py`.

## 2) Где вносить ML-изменения

Рабочая точка:

- `jobs/rag_text_processor.py`

Главные функции:

- `chunk_text()` — стратегия разбиения текста.
- `deterministic_vector()` — текущий placeholder embedding.
- `upsert_chunks_to_qdrant()` — payload для векторной БД.

## 3) Как заменить placeholder embedding на модель

Текущая реализация `deterministic_vector()` нужна для дешёвых smoke-тестов.

Рекомендуемый путь:

1. Заменить `deterministic_vector()` на вызов локального/удалённого embedding сервиса.
2. Оставить контракт длины вектора через `VECTOR_SIZE` в `.env`.
3. Обновить payload в `upsert_chunks_to_qdrant()` только при необходимости (например, добавить `model_name`, `embedding_version`).

## 4) Какие параметры настраивать через `.env`

Ключевые для ML/RAG:

- `chunk_size` (в `jobs/de_policy_config.json`)
- `chunk_overlap` (в `jobs/de_policy_config.json`)
- `VECTOR_SIZE`
- `QDRANT_COLLECTION`
- `qdrant_retries` (в `jobs/de_policy_config.json`)

Также можно менять:

- `RAW_DOCS_GLOB` (источник документов)
- все HDFS пути для переезда по слоям

## 5) Рекомендуемый рабочий цикл для экспериментов

1. Подготовить/изменить документы в `data/raw/docs`.
2. Подкрутить `CHUNK_SIZE`/`CHUNK_OVERLAP` в `.env`.
3. Запустить ingestion:
   - `docker exec -it spark bash -lc "/opt/spark/bin/spark-submit /opt/spark/jobs/ingest_docs.py"`
4. Проверить DE-метрики:
   - `pipeline_run_audit`
   - `pipeline_dq_metrics`
5. Проверить retrieval-качество на своей тестовой выборке.

## 6) Правила безопасных изменений

- Не меняйте schema/paths без необходимости: это влияет на DE-слой.
- Не удаляйте `doc_id`, `doc_signature`, `chunk_id` — это ключи консистентности.
- Если меняете embedding-модель, фиксируйте `embedding_version` в payload.
- Если меняете стратегию chunking, делайте reindex в новую коллекцию (`QDRANT_COLLECTION`), затем переключайте потребителя.

## 7) Что измерять как ML-инженеру

Минимум:

- retrieval hit@k / recall@k на эталонных запросах,
- latency embedding и upsert,
- размер индекса и рост по данным,
- влияние chunking-параметров на качество.

## 8) Что дальше улучшать

- Добавить reranker (например, cross-encoder).
- Версионировать коллекции (`rag_chunks_v1`, `rag_chunks_v2`) и делать alias switch.
- Добавить offline evaluation harness на фиксированном наборе Q/A.
