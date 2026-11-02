"""The plan is a pure function of its seed, and an injected error fires once and then goes away."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import BaseModel

from phalanx.chaos.model import FaultingModel, claimed
from phalanx.chaos.plan import (
    TRANSIENT_ERRORS,
    ChaosPlan,
    FaultKind,
    ModelFault,
    PlanShape,
    Script,
    faulted_script,
    faults_in_script,
    read_script,
)
from phalanx.core.errors import ModelServerError, TransientError
from phalanx.core.types import RunId
from phalanx.llm.interface import Message, ModelRequest, ModelRole
from phalanx.llm.scripted import InjectedError, ScriptedModelClient

pytestmark = pytest.mark.chaos

SCRIPT = Path(__file__).resolve().parents[1] / "fixtures" / "scripts" / "swarm_minimal.yaml"
SMALL: Script = {
    "recon": {"dmz": [{"output": {"said": "first"}}, {"output": {"said": "second"}}]},
    "judge": {"judge": [{"output": {"said": "allow"}}]},
}
FAULT = ModelFault(role=ModelRole.RECON, key="dmz", position=0, error=InjectedError.SERVER_ERROR)


class Said(BaseModel):
    said: str


def _request(assistant_messages: int = 0) -> ModelRequest:
    said = (Message(role="assistant", content="{}"), Message(role="user", content="go on"))
    return ModelRequest(
        run_id=RunId("run-chaos"),
        role=ModelRole.RECON,
        system="system",
        messages=(Message(role="user", content="go"), *(said * assistant_messages)),
        max_output_tokens=10,
        script_key="dmz",
    )


def _model(claims: Path, script: Script = SMALL) -> FaultingModel:
    return FaultingModel(
        ScriptedModelClient(script),
        faulted=ScriptedModelClient(faulted_script(script, (FAULT,))),
        faults=(FAULT,),
        claims=claims,
        delay_s=0.0,
    )


class TestPlan:
    def test_the_same_seed_gives_the_same_plan(self) -> None:
        script = read_script(SCRIPT)
        assert ChaosPlan.generate(11, script) == ChaosPlan.generate(11, script)

    def test_seeds_differ(self) -> None:
        script = read_script(SCRIPT)
        plans = {ChaosPlan.generate(seed, script).model_dump_json() for seed in range(20)}
        assert len(plans) > 1

    def test_the_shape_is_honored(self) -> None:
        shape = PlanShape(kills=3, drops=1, model_errors=2, latest_trigger=1)
        plan = ChaosPlan.generate(5, read_script(SCRIPT), shape)
        kinds = [fault.kind for fault in plan.timed]
        assert kinds.count(FaultKind.KILL_WORKER) == 3
        assert kinds.count(FaultKind.DROP_CONNECTIONS) == 1
        assert len(plan.model) == 2
        assert all(fault.after_completed <= 1 for fault in plan.timed)

    @pytest.mark.parametrize("seed", range(50))
    def test_only_faults_that_cost_time_are_chosen(self, seed: int) -> None:
        for fault in ChaosPlan.generate(seed, read_script(SCRIPT)).model:
            assert fault.error in TRANSIENT_ERRORS

    @pytest.mark.parametrize("seed", range(50))
    def test_every_plan_makes_the_judge_fail_on_a_reply_it_will_really_ask_for(
        self, seed: int
    ) -> None:
        """A judge request holds one user message, so only its first reply is ever asked for."""
        judged = [
            fault
            for fault in ChaosPlan.generate(seed, read_script(SCRIPT)).model
            if fault.role is ModelRole.JUDGE
        ]
        assert [fault.position for fault in judged] == [0]

    def test_a_judge_with_spare_replies_is_still_only_faulted_where_it_is_asked(self) -> None:
        script: Script = {**SMALL, "judge": {"judge": [{"output": {"said": str(n)}} for n in "ab"]}}
        for seed in range(30):
            plan = ChaosPlan.generate(seed, script, PlanShape(model_errors=3))
            assert all(f.position == 0 for f in plan.model if f.role is ModelRole.JUDGE)

    def test_a_script_with_no_judge_can_still_be_planned(self) -> None:
        script: Script = {"recon": SMALL["recon"]}
        plan = ChaosPlan.generate(1, script, PlanShape(model_errors=1))
        assert [fault.role for fault in plan.model] == [ModelRole.RECON]

    async def test_every_transient_choice_really_is_retryable(self) -> None:
        """A permanent kind would dead-letter at once and change results."""
        for error in TRANSIENT_ERRORS:
            fault = FAULT.model_copy(update={"error": error})
            client = ScriptedModelClient(faulted_script(SMALL, (fault,)))
            with pytest.raises(TransientError):
                await client.complete(_request(), Said)

    def test_attempts_outnumber_everything_the_plan_can_do(self) -> None:
        plan = ChaosPlan.generate(5, read_script(SCRIPT))
        assert plan.task_attempts() > len(plan.timed) + len(plan.model)

    def test_asking_for_more_errors_than_replies_is_refused(self) -> None:
        with pytest.raises(ValueError, match="only 3 replies"):
            ChaosPlan.generate(1, SMALL, PlanShape(model_errors=4))


class TestChaosScript:
    def test_a_fault_replaces_only_its_reply(self) -> None:
        script = faulted_script(SMALL, (FAULT,))
        assert script["recon"]["dmz"] == [{"error": "server_error"}, {"output": {"said": "second"}}]
        assert script["judge"] == SMALL["judge"]

    def test_it_reads_back_as_the_same_faults(self) -> None:
        assert faults_in_script(faulted_script(SMALL, (FAULT,))) == (FAULT,)

    async def test_a_script_alone_would_fail_every_retry(self) -> None:
        """Why ``FaultingModel`` exists: nothing in the script itself ever moves past the error."""
        client = ScriptedModelClient(faulted_script(SMALL, (FAULT,)))
        for _attempt in range(5):
            with pytest.raises(ModelServerError):
                await client.complete(_request(), Said)


class TestFaultingModel:
    async def test_the_error_fires_once_and_the_retry_gets_the_clean_reply(
        self, tmp_path: Path
    ) -> None:
        model = _model(tmp_path)
        with pytest.raises(ModelServerError):
            await model.complete(_request(), Said)
        response = await model.complete(_request(), Said)
        assert response.output == Said(said="first")

    async def test_once_means_once_across_processes(self, tmp_path: Path) -> None:
        """A replacement worker shares only the claim directory with the one that died."""
        with pytest.raises(ModelServerError):
            await _model(tmp_path).complete(_request(), Said)
        response = await _model(tmp_path).complete(_request(), Said)
        assert response.output == Said(said="first")

    async def test_other_positions_are_untouched(self, tmp_path: Path) -> None:
        response = await _model(tmp_path).complete(_request(assistant_messages=1), Said)
        assert response.output == Said(said="second")
        assert claimed(tmp_path, (FAULT,)) == ()

    async def test_a_fired_fault_can_be_seen_from_outside(self, tmp_path: Path) -> None:
        assert claimed(tmp_path, (FAULT,)) == ()
        with pytest.raises(ModelServerError):
            await _model(tmp_path).complete(_request(), Said)
        assert claimed(tmp_path, (FAULT,)) == (FAULT,)
