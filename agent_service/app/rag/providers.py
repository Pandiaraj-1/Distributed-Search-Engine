import os
from typing import Literal

import httpx
from langchain_core.prompt_values import ChatPromptValue
from pydantic import BaseModel, Field, HttpUrl, SecretStr, model_validator


class Settings(BaseModel):
    provider: Literal["openai", "ollama"]
    model: str = Field(min_length=1, max_length=160)
    base_url: HttpUrl
    key: SecretStr | None
    timeout: float = Field(gt=0, le=120)
    min_score: float = Field(ge=-1, le=1)

    @model_validator(mode="after")
    def check_endpoint(self) -> "Settings":
        url = self.base_url
        if url.username or url.password or url.query or url.fragment:
            raise ValueError("Expected a plain provider base URL")
        if self.provider == "openai" and (not self.key or url.scheme != "https"):
            raise ValueError("OpenAI requires HTTPS and an API key")
        return self

    @classmethod
    def from_env(cls) -> "Settings":
        provider = os.getenv("LLM_PROVIDER", "").strip().lower()
        default = ("https://api.openai.com/v1" if provider == "openai"
                   else "http://host.docker.internal:11434")
        return cls.model_validate({
            "provider": provider,
            "model": os.getenv("LLM_MODEL", "").strip(),
            "base_url": os.getenv("LLM_BASE_URL") or default,
            "key": os.getenv("LLM_API_KEY") if provider == "openai" else None,
            "timeout": os.getenv("RAG_TIMEOUT_SECONDS", "30"),
            "min_score": os.getenv("RAG_MIN_SCORE", "0.5"),
        })


async def complete(prompt: ChatPromptValue, settings: Settings) -> str:
    """Adapt the LangChain chat prompt to each provider's JSON mode."""
    messages = [{"role": "system" if m.type == "system" else "user", "content": m.content}
                for m in prompt.messages]
    body = {"model": settings.model, "messages": messages, "stream": False}
    headers = {}
    if settings.provider == "ollama":
        path = "/api/chat"
        body.update(format="json", options={"temperature": 0, "num_predict": 768})
    else:
        path = "/chat/completions"
        assert settings.key
        headers["Authorization"] = f"Bearer {settings.key.get_secret_value()}"
        body.update(response_format={"type": "json_object"}, max_completion_tokens=768)

    async with httpx.AsyncClient(timeout=settings.timeout, trust_env=False) as client:
        response = await client.post(str(settings.base_url).rstrip("/") + path,
                                     headers=headers, json=body)
        data = response.raise_for_status().json()
    if settings.provider == "openai":
        data = data["choices"][0]
    content = data["message"]["content"]
    if not isinstance(content, str):
        raise ValueError("Invalid provider response")
    return content
