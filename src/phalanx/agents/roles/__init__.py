"""The agent roles. Each implements ``phalanx.agents.types.Role``, and none does any I/O."""

from __future__ import annotations

from phalanx.agents.roles.baseline import BaselineRole
from phalanx.agents.roles.chainer import ChainerRole, propose_chains
from phalanx.agents.roles.common import probe_draft, recon_draft
from phalanx.agents.roles.recon import ReconRole
from phalanx.agents.roles.replay_state import ReplayAwareState
from phalanx.agents.roles.specialist import SpecialistRole
from phalanx.agents.roles.validator import ValidatorRole, rejection_reason

__all__ = [
    "BaselineRole",
    "ChainerRole",
    "ReconRole",
    "ReplayAwareState",
    "SpecialistRole",
    "ValidatorRole",
    "probe_draft",
    "propose_chains",
    "recon_draft",
    "rejection_reason",
]
