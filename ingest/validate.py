from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

ALLOWED_STATUTS = frozenset({"creee", "payee", "expediee", "livree"})
MAX_MONTANT = Decimal("100000.00")


def _parse_positive_int(value: Any, field_name: str) -> int:
    """Vérifie qu'un identifiant est présent, non booléen et entier strictement positif."""
    if value is None or isinstance(value, bool):
        raise ValueError(f"{field_name} manquant")
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} invalide ({value!r})") from exc
    if parsed <= 0:
        raise ValueError(f"{field_name} doit être > 0 (reçu {parsed})")
    return parsed


def _parse_montant(value: Any) -> Decimal:
    """Vérifie que montant est un décimal fini dans ]0, 100000]."""
    if value is None or isinstance(value, bool):
        raise ValueError("montant manquant")
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"montant non numérique ({value!r})") from exc
    if not amount.is_finite():
        raise ValueError(f"montant non fini ({value!r})")
    if amount <= 0 or amount > MAX_MONTANT:
        raise ValueError(f"montant hors bornes ]0, {MAX_MONTANT}] (reçu {amount})")
    return amount


def _parse_datetime(value: Any, field_name: str) -> datetime:
    """Convertit un datetime ou une chaîne ISO-8601 en datetime avec fuseau horaire."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str) and value.strip():
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise ValueError(f"{field_name} format de date invalide ({value!r})") from exc
    else:
        raise ValueError(f"{field_name} manquant ou invalide ({value!r})")

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def validate_commande(item: dict[str, Any]) -> tuple[bool, str | None]:
    """Applique les 4 règles qualité sur une commande avant l'entrée en staging."""
    try:
        # Règle 1 : champs obligatoires et entiers positifs
        _parse_positive_int(item.get("id"), "id")
        _parse_positive_int(item.get("client_id"), "client_id")

        # Règle 2 : borne numérique sur le montant
        _parse_montant(item.get("montant"))

        # Règle 3 : liste de valeurs permises pour le statut
        statut = item.get("statut")
        if not isinstance(statut, str) or statut not in ALLOWED_STATUTS:
            raise ValueError(
                f"statut non autorisé ({statut!r}), attendu dans {sorted(ALLOWED_STATUTS)}"
            )

        # Règle 4 : format de date valide et cohérence chronologique
        updated_at = _parse_datetime(item.get("updated_at"), "updated_at")
        if "created_at" in item:
            created_at = _parse_datetime(item.get("created_at"), "created_at")
            if updated_at < created_at:
                raise ValueError("updated_at antérieur à created_at")
    except ValueError as exc:
        return False, str(exc)

    return True, None


def partition_commandes(items: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Sépare un lot en (commandes_valides, rejets_avec_raison) avant insertion en staging."""
    valides: list[dict[str, Any]] = []
    rejets: list[dict[str, Any]] = []

    for item in items:
        ok, reason = validate_commande(item)
        if ok:
            valides.append(item)
        else:
            raw_id = item.get("id")
            rejets.append(
                {
                    "external_id": str(raw_id) if raw_id is not None else None,
                    "reason": reason or "règle non respectée",
                    "item": item,
                }
            )

    return valides, rejets
