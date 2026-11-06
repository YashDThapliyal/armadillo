"""Durable, immutable routing snapshots for real runs.

The first real worker freezes the validated routing configuration. Every later worker -- including
one recovering a crashed task or executing a deferred resumption -- uses that stored snapshot, not
whatever the local YAML says at restart time. Task selection remains a pure function of immutable
task metadata (``routing_key``/role) and this snapshot.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from pydantic import ValidationError

from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.types import RunId
from phalanx.db import Database
from phalanx.llm.router import RoutingConfig

_LOCK = "SELECT routing_config, routing_hash FROM runs WHERE id = $1 FOR UPDATE"
_FREEZE = "UPDATE runs SET routing_config = $2::jsonb, routing_hash = $3 WHERE id = $1"


def canonical_routing(config: RoutingConfig) -> str:
    """Stable JSON used for both persistence and the reproducibility fingerprint."""
    return json.dumps(config.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))


def routing_fingerprint(config: RoutingConfig) -> str:
    return hashlib.sha256(canonical_routing(config).encode("utf-8")).hexdigest()


def _restore(raw: Any, expected_hash: str) -> RoutingConfig:
    try:
        value = json.loads(raw) if isinstance(raw, str) else raw
        config = RoutingConfig.model_validate(value)
    except (json.JSONDecodeError, ValidationError) as error:
        raise PermanentError("stored routing snapshot is invalid") from error
    actual = routing_fingerprint(config)
    if actual != expected_hash:
        raise PermanentError("stored routing snapshot fingerprint does not match its contents")
    return config


async def freeze_routing(
    database: Database, run_id: RunId, proposed: RoutingConfig
) -> RoutingConfig:
    """Store ``proposed`` once, or return the configuration already frozen for this run.

    The row lock makes concurrent first workers agree on one snapshot. A restart deliberately uses
    the stored value even if its local file changed; this is what freezes retry and resumption
    assignments. Configuration contains no credentials.
    """
    async with database.transaction() as conn:
        row = await conn.fetchrow(_LOCK, run_id)
        if row is None:
            raise NotFoundError(f"no run {run_id}")
        if row["routing_config"] is not None:
            return _restore(row["routing_config"], row["routing_hash"])
        encoded = canonical_routing(proposed)
        fingerprint = routing_fingerprint(proposed)
        await conn.execute(_FREEZE, run_id, encoded, fingerprint)
        return proposed
