# Decisions

Calls made while building, so they can be checked and reversed.

| Decision | Why |
| --- | --- |
| Rate limits are 2 requests per second, burst 8, for both providers | Owner's setting. Burst 8 caps a run at 8 worker processes, because each process needs at least one token. |
| Real runs cap at $3 each and $25 in total for the session, across runs and evals | Owner's limit. Neither is raised. |
| Left two stale docstrings in `uow/interface.py`: lines 62-64 overstate coalescing, and the commit docstring says a concurrent claim "waits" where it skips | The file is a frozen contract, and changing it is a stop condition, so the text stays until the core review. The code's behavior is what the walkthrough describes. |
