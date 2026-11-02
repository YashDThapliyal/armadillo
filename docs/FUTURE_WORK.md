# What I'd build next

## Cross-run learning pool (owner's idea, 2026-11-02)

Agents share a memory pool per attack type, learn patterns across runs, and use them at runtime.

**Why it is the principled fix, not just a nice-to-have.** The first real-model runs stalled for two
reasons: independent specialists name the same capability differently, so chain search cannot link
hops, and a credential found on one host does not reach the agent probing the next. Both are exactly
what a shared, learned memory would solve.

**Shape.**
- A content-addressed pattern store, scoped across runs, keyed by service kind and by capability
  transition. It holds, for validated chains only: the observation-to-capability-name mappings that
  linked hops, and the replay call shapes that worked.
- At task load, a specialist retrieves prior patterns for its service kind, which pull its capability
  names toward a learned shared vocabulary and suggest call shapes. This makes independent agents
  converge without being handed the scenario's hidden ground truth.
- Written only when the validator confirms a chain, so the pool learns from the swarm's own proven
  results, never from the answer key.

**Risks to design around.** Overfitting to one scenario, which the generator's variety guards against;
keeping the pool strictly out of ground truth; and a new eval dimension measuring recall with the pool
cold versus warm.

**Order.** Build it after the core demo reliably finds and validates the chain, and only within the
session budget. It is a strong result to show, but it sits on top of a working swarm, not before one.
