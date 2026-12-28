import argparse
import fcntl
import json
import sys

import httpx
from tokenizers import Tokenizer

from .documents import read_pages
from .embedding import PassageSplitter, embed
from .store import VectorStore
from .sync import sync


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync a complete PostgreSQL snapshot")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    splitter = PassageSplitter(Tokenizer.from_file("/opt/bge/tokenizer.json"))
    with open("/tmp/searchx-sync.lock", "a") as lock, httpx.Client(timeout=30, trust_env=False) as client:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = sync(read_pages(sys.stdin), VectorStore(client), splitter.split_text,
                      embed, args.dry_run)
    print(json.dumps({"dry_run": args.dry_run, **report}))


if __name__ == "__main__":
    main()
