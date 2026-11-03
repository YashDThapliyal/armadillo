# Decisions

Calls made while building, so they can be checked and reversed.

| Decision | Why |
| --- | --- |
| Rate limits are 2 requests per second, burst 8, for both providers | Owner's setting. Burst 8 caps a run at 8 worker processes, because each process needs at least one token. |
| Real runs cap at $3 each and $25 in total for the session, across runs and evals | Owner's limit. Neither is raised. |
| Left two stale docstrings in `uow/interface.py`: lines 62-64 overstate coalescing, and the commit docstring says a concurrent claim "waits" where it skips | The file is a frozen contract, and changing it is a stop condition, so the text stays until the core review. The code's behavior is what the walkthrough describes. |
| `test_four_processes_really_shared_the_work` gets no fix | It passed 20 of 20 on a clean copy. Its one failure was in a run deliberately broken for a mutation check, where a failing task ended the run early. Workers use a slowed model that holds each lease long enough for all four to get work. |
| `test_a_return_to_an_earlier_value_is_logged` gets no fix | It failed once while other agents were running tests on the same server, then passed 8 of 8 alone. It matches the accepted limit in `REVIEW_LOG.md`: budget dedupe reads lag behind any open transaction on the server. It affects only the replayed history of a brief reservation, and CI runs have no such neighbor. |
| Strong roles (chainer, judge, baseline) route to the OpenAI strong model, not the Anthropic one | The owner directed using their API credits for the swarm. In run r1, the Anthropic strong model refused the chainer prompt 12 times on cyber-content policy, so no chain search completed. The scenario is a fictional closed simulator. Recon stays on Anthropic and specialist on OpenAI, so both providers are still exercised. Refusals still never fail over, so this is a routing choice, not an automated evasion. |
| Eval `ModelRole.BASELINE` is defined but the baseline runs the swarm roles in a one-agent, one-worker configuration, not a single agent whose every call uses one strong model | Part 10's comparison is the swarm versus one agent with the same tools and budget, which this provides. Routing every baseline call to one strong model needs a role resolver change in the worker, which I will wire when running the real baseline-vs-swarm matrix, not before. |
