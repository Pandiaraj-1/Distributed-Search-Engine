"""Fetch the pinned FastEmbed weights once during the Docker build."""
from pathlib import Path
from urllib.request import urlretrieve

revision = "aa8f8b060edb00e03bfdd08813a2949946c8ba55"
base = f"https://huggingface.co/Qdrant/bge-small-en-v1.5-onnx-Q/resolve/{revision}"
folder = Path("/opt/bge")
folder.mkdir(exist_ok=True)
for name in ("model_optimized.onnx", "config.json", "tokenizer.json",
             "tokenizer_config.json", "special_tokens_map.json", "vocab.txt"):
    urlretrieve(f"{base}/{name}", folder / name)
