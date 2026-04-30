import hashlib
import json
import os
import urllib.error
import urllib.request

from langchain_text_splitters import RecursiveCharacterTextSplitter


QDRANT_URL = os.getenv("QDRANT_URL", "http://qdrant:6333")
QDRANT_COLLECTION = os.getenv("QDRANT_COLLECTION", "rag_chunks")
VECTOR_SIZE = int(os.getenv("VECTOR_SIZE", "16"))


def deterministic_vector(text: str, dim: int = VECTOR_SIZE):
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    values = []
    for i in range(dim):
        values.append(digest[i % len(digest)] / 255.0)
    return values


def chunk_text(text: str, chunk_size: int, overlap: int):
    text = (text or "").strip()
    if not text:
        return []

    splitter = RecursiveCharacterTextSplitter(
        chank_size=chunk_size,
        chunk_overlap=overlap,
    )

    return splitter.split_text(text)


def ensure_collection():
    payload = {
        "vectors": {
            "size": VECTOR_SIZE,
            "distance": "Cosine",
        }
    }
    qdrant_put(
        f"/collections/{QDRANT_COLLECTION}",
        payload,
        timeout=15,
    )


def upsert_chunks_to_qdrant(chunk_rows):
    points = []
    for row in chunk_rows:
        chunk_id = row["chunk_id"]
        vector = deterministic_vector(row["chunk_text"])
        points.append(
            {
                "id": chunk_id,
                "vector": vector,
                "payload": {
                    "doc_id": row["doc_id"],
                    "source_path": row["source_path"],
                    "chunk_text": row["chunk_text"],
                    "ingested_at": row["ingested_at"],
                },
            }
        )

    if not points:
        return

    qdrant_put(
        f"/collections/{QDRANT_COLLECTION}/points?wait=true",
        {"points": points},
        timeout=30,
    )


def delete_doc_ids_from_qdrant(doc_ids):
    for doc_id in doc_ids:
        qdrant_post(
            f"/collections/{QDRANT_COLLECTION}/points/delete?wait=true",
            {
                "filter": {
                    "must": [
                        {
                            "key": "doc_id",
                            "match": {"value": doc_id},
                        }
                    ]
                }
            },
            timeout=30,
        )


def qdrant_put(path: str, payload: dict, timeout: int = 30):
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url=f"{QDRANT_URL}{path}",
        data=body,
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            if response.status >= 400:
                raise RuntimeError(f"Qdrant request failed with status={response.status}")
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Qdrant HTTP error: {exc.code} {exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Qdrant URL error: {exc.reason}") from exc


def qdrant_post(path: str, payload: dict, timeout: int = 30):
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url=f"{QDRANT_URL}{path}",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            if response.status >= 400:
                raise RuntimeError(f"Qdrant request failed with status={response.status}")
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Qdrant HTTP error: {exc.code} {exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Qdrant URL error: {exc.reason}") from exc
