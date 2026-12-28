"""Isolated standalone Qdrant. No access to configured SearchX endpoints."""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

import httpx
from tokenizers import Tokenizer

from agent_service.app.ingestion import embedding, store
from agent_service.app.ingestion.documents import Page
from agent_service.app.ingestion.sync import sync
from agent_service.app.semantic import SearchRequest, retrieve


def main():
    executable, weights, dataset = sys.argv[1:]
    with tempfile.TemporaryDirectory() as root, httpx.Client(trust_env=False, timeout=20) as client:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        url = f"http://127.0.0.1:{port}"
        env = dict(QDRANT__SERVICE__HOST="127.0.0.1", QDRANT__SERVICE__HTTP_PORT=str(port),
                   QDRANT__SERVICE__GRPC_PORT="0", QDRANT__TELEMETRY_DISABLED="true")
        server = subprocess.Popen([str(Path(executable).resolve()), "--disable-telemetry"],
                                  cwd=root, env=env, stdout=subprocess.DEVNULL)
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("Fixture server stopped")
                try:
                    if client.get(url).json()["version"] == "1.13.6":
                        break
                except httpx.ConnectError:
                    time.sleep(.1)
            else:
                raise RuntimeError("Expected Qdrant v1.13.6")
            model = embedding.TextEmbedding(model_name=embedding.MODEL, specific_model_path=weights, threads=2)
            split = embedding.PassageSplitter(Tokenizer.from_file(str(Path(weights)/"tokenizer.json")))
            data = json.loads(Path(dataset).read_bytes())
            rows = {}
            with patch.dict(os.environ, QDRANT_URL=url), patch.object(embedding, "model", return_value=model):
                for group in sorted({d["corpus"] for d in data["documents"]}):
                    pages = [Page(id=d["id"], url=d["url"], title=d["title"], content=d["text"],
                                  crawled_at=None) for d in data["documents"] if d["corpus"] == group]
                    store.COLLECTION = "eval63_" + group
                    vs = store.VectorStore(client)
                    assert client.get(vs.base).status_code == 404
                    print(sync(pages, vs, split.split_text, embedding.embed, False), file=sys.stderr)
                    for c in data["cases"]:
                        if c["corpus"] == group:
                            rows[c["id"]] = [h.model_dump(mode="json") for h in
                                             retrieve(SearchRequest(query=c["question"], top_k=5))]
            print(json.dumps(rows))
        finally:
            server.terminate()
            server.wait(timeout=10)


if __name__ == "__main__":
    main()
