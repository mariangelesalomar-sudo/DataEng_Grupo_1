"""GET HTTP con reintentos y backoff exponencial (respeta Retry-After)."""

from __future__ import annotations

import time
from typing import Any, Callable, Mapping

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class HttpError(RuntimeError):
    def __init__(self, message: str, status: int | None = None, url: str | None = None):
        super().__init__(message)
        self.status = status
        self.url = url


def get_with_retry(
    session: Any,
    url: str,
    params: Mapping[str, Any] | None = None,
    *,
    max_retries: int = 5,
    backoff_seconds: float = 10.0,
    timeout_seconds: float = 60.0,
    sleep: Callable[[float], None] = time.sleep,
) -> Any:
    """Devuelve la respuesta (status 200) o lanza HttpError tras agotar reintentos.

    `session` es un requests.Session (o cualquier objeto con .get compatible).
    """
    last_error = ""
    last_status: int | None = None
    for attempt in range(max_retries + 1):
        try:
            response = session.get(url, params=params, timeout=timeout_seconds)
        except Exception as exc:  # errores de red: se reintentan
            last_error, last_status = f"{type(exc).__name__}: {exc}", None
        else:
            if response.status_code == 200:
                return response
            last_status = response.status_code
            last_error = f"HTTP {response.status_code}: {response.text[:300]}"
            if response.status_code not in RETRYABLE_STATUS:
                break
            retry_after = response.headers.get("Retry-After") if response.headers else None
            if retry_after and str(retry_after).isdigit() and attempt < max_retries:
                sleep(float(retry_after))
                continue
        if attempt < max_retries:
            sleep(backoff_seconds * (2**attempt))
    raise HttpError(f"GET {url} falló: {last_error}", status=last_status, url=url)
