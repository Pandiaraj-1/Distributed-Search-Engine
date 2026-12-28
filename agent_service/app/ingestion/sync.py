from collections.abc import Callable, Iterable
from hashlib import sha256

from pydantic import ValidationError

from .documents import URL, Page, passages
from .store import VectorStore


def sync(pages: Iterable[Page], store: VectorStore, split: Callable[[str], list[str]],
         encode: Callable[[list[str]], list[list[float]]], dry_run: bool) -> dict:
    existing = dict(store.fingerprints()) if store.prepare(dry_run) else {}
    report = dict(pages=0, skipped=0, chunks=0, unchanged=0, changed=0, stale=0, metadata_only=0)
    pending = []

    def flush() -> None:
        if not pending:
            return
        vectors = encode([p["payload"]["text"] for p in pending])
        for point, vector in zip(pending, vectors, strict=True):
            point["vector"] = vector
        store.upsert(pending.copy())
        pending.clear()

    for page in pages:
        report["pages"] += 1
        try:
            url = URL.validate_python(page.url)
            if url.username or url.password or len(page.title or "") > 2048:
                report["skipped"] += 1
                continue
        except ValidationError:
            report["skipped"] += 1
            continue
        chunks = split((page.content or "").strip())
        if not chunks:
            report["skipped"] += 1
            continue
        for chunk in passages(page, chunks):
            report["chunks"] += 1
            fingerprint = sha256(chunk.model_dump_json().encode()).hexdigest()
            previous, text_hash = existing.pop(chunk.chunk_id, (None, None))
            if previous == fingerprint:
                report["unchanged"] += 1
                continue
            report["changed"] += 1
            # Embeddings depend only on passage text within this model collection.
            metadata_only = text_hash == chunk.content_hash
            if metadata_only:
                report["metadata_only"] += 1
            if not dry_run:
                payload = chunk.model_dump(mode="json")
                payload["fingerprint"] = fingerprint
                if metadata_only:
                    store.replace_payload(chunk.chunk_id, payload)
                    continue
                pending.append({"id": chunk.chunk_id, "payload": payload})
                if len(pending) == 16:
                    flush()

    if not report["chunks"]:
        raise ValueError("No usable source passages. Refusing reconciliation.")
    flush()
    stale = list(existing)
    report["stale"] = len(stale)
    if not dry_run:
        for start in range(0, len(stale), 256):
            store.delete_stale(stale[start:start + 256])
    return report
