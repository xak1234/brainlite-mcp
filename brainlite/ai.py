"""Bounded embedding calls to the owner's loopback model server."""

import asyncio
import hashlib
import math
import time
from collections import OrderedDict
from collections.abc import Sequence
from typing import Any

import httpx2

from .config import private_endpoint


class EmbeddingUnavailable(Exception):
    """The local service could not return usable embeddings."""


class EmbeddingOffline(EmbeddingUnavailable):
    """Transport or temporary availability failure; pending work can resume."""


def chunk_input(title: str, heading: str, text: str) -> str:
    return (title + "\n" + heading + "\n\n" + text)[:8000]


class Embeddings:
    def __init__(self, config: dict[str, Any], *, transport: Any = None):
        ai = config["ai"]
        if ai["embed_dims"] != 1024 or ai["embed_batch"] != 32:
            raise ValueError("unsupported embedding configuration")
        self.model = ai["embed_model"]
        self.cache_size = config["search"]["cache_size"]
        self.cache: OrderedDict[bytes, list[float]] = OrderedDict()
        self.retry_at = 0.0
        self.client = httpx2.AsyncClient(
            base_url=private_endpoint(ai["base_url"]) + "/", trust_env=False, follow_redirects=False, transport=transport
        )

    async def endpoint_status(self) -> str:
        """Probe the local model catalogue without starting an inference request."""
        try:
            async with asyncio.timeout(3):
                response = await self.client.get("models", timeout=3)
                return "up" if response.is_success else "down"
        except (TimeoutError, httpx2.RequestError):
            return "down"

    async def aclose(self) -> None:
        await self.client.aclose()

    async def _batch(
        self, inputs: Sequence[str], seconds: float, attempts: int
    ) -> list[list[float]]:
        if not 1 <= len(inputs) <= 32 or not 1 <= attempts <= 3:
            raise ValueError("embedding batch or attempt count out of bounds")
        try:
            async with asyncio.timeout(seconds):
                for attempt in range(1, attempts + 1):
                    try:
                        response = await self.client.post(
                            "embeddings", json={"model": self.model, "input": list(inputs)},
                            timeout=httpx2.Timeout(seconds, connect=0.3),
                        )
                        response.raise_for_status()
                    except httpx2.HTTPStatusError as exc:
                        if attempt < attempts and (
                            exc.response.status_code in (408, 429) or exc.response.status_code >= 500
                        ):
                            continue
                        if exc.response.status_code in (408, 429, 502, 503, 504):
                            raise EmbeddingOffline("embedding endpoint temporarily unavailable") from None
                        raise EmbeddingUnavailable("embedding endpoint returned an error") from None
                    except httpx2.RequestError:
                        if attempt < attempts:
                            continue
                        raise EmbeddingOffline("embedding endpoint unavailable") from None
                    try:
                        data = response.json()
                        rows = sorted(data["data"], key=lambda item: item["index"])
                        if data.get("model", self.model) != self.model or len(rows) != len(inputs):
                            raise ValueError
                        vectors: list[list[float]] = []
                        for index, item in enumerate(rows):
                            vector = item["embedding"]
                            if type(item["index"]) is not int or item["index"] != index:
                                raise ValueError
                            if isinstance(vector, list) and len(vector) != 1024:
                                raise EmbeddingUnavailable(f"Embedding model returned {len(vector)} dimensions; expected 1024")
                            if not isinstance(vector, list):
                                raise ValueError
                            if not all(type(v) in (int, float) and math.isfinite(v) for v in vector):
                                raise ValueError
                            if not any(vector):
                                raise ValueError
                            vectors.append(vector)
                        return vectors
                    except (ValueError, KeyError, TypeError, OverflowError):
                        raise EmbeddingUnavailable("invalid embedding response") from None
        except TimeoutError:
            raise EmbeddingOffline("embedding deadline exceeded") from None
        raise AssertionError("unreachable batch retry state")

    async def embed_batch(self, inputs: Sequence[str], *, attempts: int = 1) -> list[list[float]]:
        """The worker owns durable retries. Optional transport retries share one 60 s deadline."""
        return await self._batch(inputs, 60.0, attempts)

    async def query(self, text: str) -> list[float] | None:
        key = hashlib.sha256((self.model + "\n" + text).encode()).digest()
        if key in self.cache:
            self.cache.move_to_end(key)
            return self.cache[key]
        if time.monotonic() < self.retry_at:
            return None
        try:
            vector = (await self._batch([text], 1.5, 1))[0]
        except EmbeddingUnavailable:
            self.retry_at = time.monotonic() + 30
            return None
        self.cache[key] = vector
        if len(self.cache) > self.cache_size:
            self.cache.popitem(last=False)
        return vector
