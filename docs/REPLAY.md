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

## What the UI shows, and what it does not

The UI replays events. It surfaces every tool call, supervisor decision, finding, and chain step,
plus a short (200-character) summary of each agent's rationale. The models' full, verbatim
reasoning is in `replay_script.json`, not in the event stream. Surfacing the full reasoning text in
the UI would mean widening the per-step summary, which is a separate decision (it changes how much
untrusted model text is stored per event); it is not done here.
