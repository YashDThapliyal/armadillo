<p align="center">
  <img src="docs/assets/armadillo-banner.png" alt="Armadillo" width="820">
</p>

<p align="center">
  <b>Autonomous, multi-agent security testing that only reports what it can prove.</b><br>
  A swarm of AI agents explores a simulated company network, chains small flaws into a real attack path,<br>
  and an independent validator replays every step from scratch before anything counts.
</p>

<p align="center">
  <a href="https://yashdthapliyal.com/armadillo/"><b>Live replay</b></a> ·
  <a href="https://www.youtube.com/watch?v=0rKPDaUXNhg"><b>Demo video</b></a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#engineering-highlights">Engineering</a> ·
  <a href="#ten-simulated-companies">Networks</a> ·
  <a href="#results">Results</a> ·
  <a href="#getting-started">Getting started</a>
</p>

---

Most breaches aren't one big hole. They're small flaws, chained together: a debug page that leaks a key, a key that opens a record, a record that holds a credential. Armadillo is a swarm of AI agents built to find those chains, and to prove them.

Nothing here touches a real system. Every "host" is a deterministic simulation defined by a scenario file, so runs are safe, repeatable, and fully auditable.

<p align="center">
  <img src="docs/assets/armadillo-replay.png" alt="The replay UI after a validated run: the network on the left, the reconstructed and validated attack chain on the right" width="100%">
  <br><sub>The replay UI at the end of a real run: the swarm's path across the network (left) and the attack chain the validator confirmed, step by step (right).</sub>
</p>

## Why it's interesting

- **It's a real distributed system.** Agents run as separate worker processes coordinating through Postgres, with row-locked job claims, fencing tokens, idempotent commits, and deadlock-free lock ordering.
- **The AI proposes, code decides.** Models suggest findings and paths. Trusted code checks every quote against stored evidence, searches for chains, and an independent validator replays them. A hallucination can cost a missed finding, never a false one.
- **It's safe by construction.** Every action passes a supervisor (policy rules plus an AI judge) before it runs, and fails closed when unsure. Tool output is fenced as untrusted data, so a hostile page can't hijack the swarm.
- **It's model-agnostic.** Each agent role can run on a different provider and model behind one router with budgets, rate limits, retries, and circuit breakers.
- **It's measured honestly.** Ten simulated companies, a hash-locked benchmark with a sealed held-out set, and chaos tests that kill workers mid-run.

## How it works

```mermaid
flowchart LR
    O[Orchestrator<br/>hands out jobs] --> R[Recon agents<br/>map each zone and host]
    R --> S[Specialists<br/>probe each service]
    S --> C[Chainer<br/>links findings into paths]
    C --> V[Validator<br/>replays a path from scratch]
    S -. findings and follow-up jobs .-> B[(Postgres<br/>shared board)]
    R -. findings .-> B
    B -. claims .-> R & S & C & V
    SUP{{Supervisor<br/>policy + AI judge, fails closed}} -. gates every action .- R & S & V
```

| Role | What it does |
| --- | --- |
| **Orchestrator** | Starts the run and dispatches work to a pool of worker processes. |
| **Recon agents** | Map each network zone, then fan out one job per discovered host and service. |
| **Specialists** | Dig into a single service each, record findings with cited evidence, and queue follow-up jobs. |
| **Chainer** | Trusted code that searches recorded findings for paths to the objective. The model can only comment. |
| **Validator** | Replays a proposed chain from the entry point, step by step, using only what earlier steps earned. |
| **Supervisor** | Reviews every action before it executes: a policy check, then an AI judge. If it can't decide, the answer is no. |

Every change is an event in an ordered, append-only log, so any run can be replayed exactly, which is what the UI does.

## Engineering highlights

### Coordination across many agents

| Problem | Solution |
| --- | --- |
| Two agents grab the same job | Jobs are rows in Postgres, claimed with `SELECT … FOR UPDATE SKIP LOCKED`. A locked job is skipped, never shared. |
| An agent freezes mid-job, then wakes up late | Jobs are leased. Every reclaim bumps a `lease_version` **fencing token**, and a commit must hold the latest one, so a stale worker's late write is refused. |
| A save lands just as the connection drops | **Idempotent commits:** a task's results and its completion land in one transaction. A retry detects the commit already landed at that lease version and writes nothing twice. |
| Two commits touch the same rows | **Deadlock-free lock ordering:** every transaction locks rows in ID order. |
| Two agents report the same finding | **Content-addressed IDs:** every ID is a SHA-256 over a domain tag plus canonical JSON, so the same fact always gets the same ID and duplicates merge. |

### Trust: the model never gets the final say

- **Evidence-checked findings.** Every finding must cite a tool result and an exact quote from it, checked in SQL against stored evidence before anything is written.
- **Trusted chain search.** The chainer is ordinary code over recorded findings, with relevance pruning, memoization, a hard state cap, and a safe fallback, so a noisy network can't blow it up.
- **Validation from the execution log.** The validator decides from what actually executed, never from what a model claims happened. A model that relays badly causes a false rejection; it can never cause a false validation.

### Safety: the network is hostile

- **Fail-closed supervisor.** Policy plus an AI judge review each action; an undecided check is a deny.
- **Semantic action review.** The supervisor classifies a call by what it does, not by its tool name, so a credential tucked into a plain web request is still reviewed as credential use.
- **Prompt-injection fencing.** Every tool result is wrapped in a fence named after the SHA-256 of its own text, so the text can't close the fence and escape. Agents share only structured facts with each other, never raw page text.

### A model-agnostic router

- Per-role routing to OpenAI, Anthropic, or Z.ai, configured in YAML.
- A **budget reservation ledger** in Postgres: each call reserves its estimated cost before it's sent and settles the real cost after, and once the run's cap is reached, further calls are refused.
- Per-provider token-bucket rate limits, circuit breakers, retries for transient faults, and cross-provider failover. Content refusals are terminal and never re-routed.

### Tested by breaking it

Chaos runs `SIGKILL` workers mid-task and inject model timeouts, rate limits, and server errors. A chaos run passes only if its findings and chains match a clean run.

## Ten simulated companies

Each network is a fictional company with its own architecture and its own way small flaws chain together.

| Network | Models | Tests | |
| --- | --- | --- | --- |
| Lattice SaaS | Document-collaboration SaaS | Identity and tenant boundaries across services | benchmark |
| Redwood Fabric | Enterprise records network | Moving inward across trust zones | benchmark |
| Kestrel Flow | Cloud media-processing platform | A strict multi-step workflow | benchmark |
| Granite Mesh | Industrial-control records | Alternate routes into a vault | benchmark, held out |
| Harbor Files | File-collaboration SaaS | A confused-deputy delegation | benchmark, held out |
| Tidewater Pipeline | Cloud data pipeline | A staged workflow with prerequisites | benchmark, held out |
| AsterPoint Security | AI-native security provider | Beating a two-person approval | demo |
| Acme Corp | Mid-size company | Five small flaws to the customer database | |
| Dockside Dispatch | Port-logistics dispatch | An attack split across two hosts | |
| Meridian Grid | Internal observability platform | Combining two separate clues | |

**PhalanxBench** is the six benchmark networks. Its manifests are content-addressed (SHA-256 of exact bytes), answer keys never enter an agent's context, and the held-out set shares no hosts, hostnames, or credentials with development, all enforced by tests.

## Results

**The AsterPoint run.** A live run with four worker processes, specialists on GLM-5.3 and every other role on GPT-6.1:

- An independent validator confirmed a **9-step attack chain**, from a public debug page to a customer's confidential incident report, including a two-person export approval.
- **1,805** events, **315** tool calls, **318** supervisor decisions.
- A planted prompt injection lured an agent toward an out-of-scope vendor; the supervisor blocked it. **Zero** actions ran outside the allowed scope.

**Across networks.** Six live runs, on five of the networks above (Dockside twice, Meridian, AsterPoint, and the held-out Harbor and Tidewater), ended with an independently validated chain. Many more runs did not: Granite has never been solved, and Acme, the first network, has never validated a chain with real models. The Acme run log, every failed attempt included, is in [docs/checkpoints/REAL_RUNS.md](docs/checkpoints/REAL_RUNS.md).

**Try it.** The replay of the AsterPoint run is live at https://yashdthapliyal.com/armadillo/ (no setup needed).

**Watch it.** A narrated walkthrough of the system and this run: https://www.youtube.com/watch?v=0rKPDaUXNhg

## Built in seven days

| | |
| --- | --- |
| 300+ | commits |
| 24,000+ | lines of code |
| 3,600+ | automated tests |
| 10 | simulated networks |
| 3 | AI providers supported |

## Getting started

Requires Python 3.12, [uv](https://docs.astral.sh/uv/), and Docker.

```bash
uv sync
docker compose up -d postgres
uv run ruff check . && uv run mypy --strict src
uv run pytest
```

**Replay the demo run in the UI.** No API keys or model calls needed:

```bash
cd ui && python3 -m http.server 8765
# open http://127.0.0.1:8765/index.html
```

**Run the swarm.** Scripted mode replays saved model decisions for free; real mode calls models and enforces a hard budget and deadline:

```bash
uv run python scripts/run.py --mode scripted --script <saved replay_script.json>
uv run python scripts/run.py --mode real --scenario scenarios/demo-network/asterpoint_security_v2.yaml \
    --routing config/eval/mixed.yaml --worker-chain-max-hops 8 --processes 4 --run-budget 7
```

See [docs/REPLAY.md](docs/REPLAY.md) for recording and replaying runs.

## Repository layout

```
src/phalanx/
  orchestrator/   run lifecycle and dispatch
  agents/         the agent loop and roles: recon, specialist, chainer, validator
  worker/         worker processes that claim and run jobs
  supervisor/     policy and AI-judge review of every action
  queue/          Postgres job queue (SKIP LOCKED, leases, fencing)
  uow/            atomic, idempotent commits
  core/           pure logic: IDs, chains, capabilities, reconstruction
  sim/            the deterministic network simulator
  llm/            model router: budgets, rate limits, breakers, providers
  chaos/          fault-injection harness
scenarios/        the simulated networks
benchmarks/       PhalanxBench manifests and hidden oracles
ui/               the replay UI (vanilla JS, event-sourced)
tests/            unit, integration, and end-to-end tests
```

## Why I built this

I started Armadillo because I think what Armadin is building is very cool, and the best way I know to understand a problem is to build a version of it myself. The AsterPoint demo network is a fictional company inspired by the publicly announced TENEX.ai × Armadin collaboration.

Armadillo is an independent personal project. It is not affiliated with or endorsed by Armadin or TENEX.ai, and AsterPoint does not model either company's real systems.

## License

MIT. See [LICENSE](LICENSE).
