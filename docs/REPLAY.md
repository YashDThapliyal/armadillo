# Replaying a saved run for a demo

A run now records what its models actually said and did, so a finished run can be replayed later
with no model calls, deterministically and for free. This is how you demo a real run after it has
completed (for example, once a real run finally lights up the full chain).

## What is captured

Every run writes, into its log directory (`.phalanx/runs/<label>-<seed>-<id>/` by default):

- `replies-<pid>.jsonl` — one file per worker process, a line per completed model reply, holding
  the role, the script key, and the model's full output verbatim.
- `replay_script.json` — those files merged at run end into one script: `role -> script_key ->
  ordered replies`. This is exactly the format `ScriptedModelClient` loads.

Capture goes through the existing model-client wrapper, so it adds no model calls and changes no
behaviour. Only successful replies are recorded; a run that ends on a terminal model error does not
replay in full.

## How to replay

Point a scripted run at the saved `replay_script.json`:

```
uv run python scripts/run.py --mode scripted --label replay --seed <same seed> \
    --processes <same P> --concurrency <same C> \
    --script .phalanx/runs/<the real run>/replay_script.json
```

It re-executes the saved decisions against the simulator with no API keys and no spend, producing
the same events. The live UI (`python -m phalanx.api`) streams those events, so the attack unfolds
on screen: recon, each specialist's tool calls, the chain proposal, and the validator reaching the
crown jewel. To keep a run for a demo, copy its log directory somewhere outside `.phalanx/runs`,
which is cleaned between runs.

## Seeing the full reasoning in the UI

The event stream still carries only a short (200-character) summary of each agent's rationale, and
that is unchanged. The models' full, verbatim reasoning lives in `replay_script.json`. A separate
Transcript panel surfaces it without touching events: start the API pointed at the saved run's
directory,

```
python -m phalanx.api --transcript-dir .phalanx/runs/<the saved run> [...]
```

and the UI's Transcript tab lists every agent and step. Each step is collapsed by default; expand
one (opt-in) to read that agent's full reasoning. The text is rendered as plain text only, never as
HTML, because it is verbatim model output. With no `--transcript-dir`, the panel is empty and the
rest of the UI is unchanged.

## ArmaDillo: the replay interface

`ui/index.html` replays a recorded run as two synchronized panels: the network the swarm explores,
and the evidence it builds. Everything on screen is derived from the event log at the playhead, so
seeking re-derives state rather than replaying animations.

```bash
cd ui && python3 -m http.server 8765
# http://127.0.0.1:8765/  Space plays and pauses, [ and ] jump between milestones
```

Useful links: `?at=<position|milestone|end>`, `?speed=2`, `?autoplay=1`, `?tab=briefing`,
`?select=card:<id>`, `?source=fixtures/<run>.jsonl`, `?run=<id>` (API history), `?run=<id>&live=1`.
The previous dashboard, with its run controls, is still at `ui/classic.html`.

The event stream has no capability data, so a run can carry two optional files beside its `.jsonl`:

| File | Made by | Holds |
|---|---|---|
| `<run>.provenance.json` | `scripts/export_run_provenance.py` | Trusted grants and requirements, shared capabilities, quoted relations. Sanitized, read from the run's database in a READ ONLY transaction. |
| `<run>.briefing.json` | `scripts/generate_briefing.py` | The cached model narration, keyed to the chain and its evidence revision. |

Without a sidecar, findings still appear but stay unlinked until the run proposes a chain, and links
then show chain order only. Without a matching briefing, the panel shows a summary built directly
from the verified record. A replay never calls a model.

The three states mean specific things:

- **Observed:** an agent ran it and the run recorded the result.
- **Inferred:** one finding's trusted grant is what another's weakness requires, or an agent reported
  a connection with a quoted line of evidence. Not independently replayed.
- **Validated:** the chain's `chain_validated` event has landed. `Replayed` marks a hop the validator
  has re-run while that verdict is still pending.

Playback is directed: `directedPace` in `ui/playback.js` derives the pacing from the run's own events.
Recon waves, reported findings, supervisor blocks, the chain proposal and the validator's replay run
at the base rate with holds, and everything else runs at 4×. Events always apply in recorded order,
the on-screen clock always shows recorded time, and the 1×, 2× and 4× buttons scale the whole thing.
