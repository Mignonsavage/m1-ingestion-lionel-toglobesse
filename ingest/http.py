import random
import time
from typing import Any

import requests

TRANSIENT_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def _extract_error_message(resp: requests.Response) -> str:
    """Extrait un message lisible depuis une réponse HTTP en erreur."""
    try:
        data = resp.json()
        if isinstance(data, dict) and "message" in data:
            return str(data["message"])
    except ValueError:
        pass
    return resp.text.strip() or resp.reason or f"HTTP {resp.status_code}"


def _compute_delay(
    attempt: int,
    base_delay: float,
    max_delay: float,
    resp: requests.Response | None = None,
) -> float:
    """Calcule le délai d'attente avec Retry-After ou backoff exponentiel + jitter, plafonné."""
    if resp is not None:
        retry_after = resp.headers.get("Retry-After")
        if retry_after is not None:
            try:
                return min(max_delay, max(0.0, float(retry_after)))
            except ValueError:
                pass
    backoff = base_delay * (2 ** (attempt - 1))
    jitter = random.uniform(0.0, 0.5)
    return min(max_delay, backoff + jitter)


def get_with_retry(
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: int = 10,
    max_attempts: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
) -> requests.Response:
    """Exécute un GET HTTP avec retry sur erreurs réseau, 429 et 5xx (jamais sur les autres 4xx)."""
    last_exc: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=timeout)
        except requests.RequestException as exc:
            last_exc = exc
            if attempt == max_attempts:
                raise
            time.sleep(_compute_delay(attempt, base_delay, max_delay))
            continue

        if resp.status_code < 400:
            return resp

        if resp.status_code in TRANSIENT_STATUS_CODES or resp.status_code >= 500:
            last_exc = requests.HTTPError(
                f"HTTP {resp.status_code} sur {url} : {_extract_error_message(resp)}",
                response=resp,
            )
            if attempt == max_attempts:
                raise last_exc
            time.sleep(_compute_delay(attempt, base_delay, max_delay, resp=resp))
            continue

        # Erreurs 4xx non transitoires (ex: 401, 403, 404) : arrêt immédiat sans retry
        raise requests.HTTPError(
            f"HTTP {resp.status_code} sur {url} : {_extract_error_message(resp)}",
            response=resp,
        )

    assert last_exc is not None
    raise last_exc


def fetch_json(
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: int = 10,
) -> Any:
    """Appelle une URL HTTP GET avec retry et renvoie la réponse JSON décodée."""
    resp = get_with_retry(url, params=params, headers=headers, timeout=timeout)
    return resp.json()
