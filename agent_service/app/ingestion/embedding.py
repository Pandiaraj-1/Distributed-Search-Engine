from functools import lru_cache

from fastembed import TextEmbedding
from langchain_text_splitters import TextSplitter
from tokenizers import Tokenizer

from .documents import DIMENSION, MODEL


class PassageSplitter(TextSplitter):
    """Slice the original text using BGE offsets, leaving room for special tokens."""

    def __init__(self, tokenizer: Tokenizer, size: int = 500, overlap: int = 75):
        super().__init__(chunk_size=size, chunk_overlap=overlap)
        if not 0 <= overlap < size <= 510:
            raise ValueError("Invalid BGE window")
        tokenizer.no_truncation()
        tokenizer.no_padding()
        self.tokenizer = tokenizer

    def split_text(self, text: str) -> list[str]:
        offsets = self.tokenizer.encode(text, add_special_tokens=False).offsets
        result = []
        for start in range(0, len(offsets), self._chunk_size - self._chunk_overlap):
            end = min(start + self._chunk_size, len(offsets))
            result.append(text[offsets[start][0]:offsets[end - 1][1]])
            if end == len(offsets):
                break
        return result


@lru_cache(maxsize=1)
def model() -> TextEmbedding:
    return TextEmbedding(model_name=MODEL, specific_model_path="/opt/bge", threads=2)


def embed(texts: list[str], *, query: bool = False) -> list[list[float]]:
    encoder = model().query_embed if query else model().passage_embed
    vectors = [v.tolist() for v in encoder(texts)]
    if len(vectors) != len(texts) or any(len(v) != DIMENSION for v in vectors):
        raise ValueError("Unexpected FastEmbed output shape")
    return vectors
