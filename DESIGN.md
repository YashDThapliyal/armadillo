# Phalanx design

The full design document arrives in a later phase. This file currently records known limitations and
the definition chain recall is measured against.

## How chain recall is measured

Chain recall is measured against irredundant ground-truth chains, the same definition chain search
returns. A chain is irredundant if no step can be removed with it still reaching the target. Two
orderings of one set of weaknesses count as one chain, and so does `chains_found` in a run report.

## Known limitations

- **Chain search returns irredundant chains only.** It does not enumerate every valid sequence.
  Padding a chain with unrelated steps or reordering independent steps does not describe a different
  attack path, and counting them would make enumeration explode and make recall meaningless.
  `is_valid_chain` still answers the broader question for any given sequence.

- **Rate limit spacing can drift.** The limiter is client side, so an event loop stall between a token
  and the send can bring two calls closer together than the rate allows. The cost is an occasional
  extra 429, which backoff handles, with no budget or safety impact.

- **A stopped run's search follow-ups are not fully proven.** The schema does not record which chain
  search absorbed which trigger, so in a run stopped early, a surviving search excuses a missing search
  follow-up. Stopped runs make no coverage claim. Completed runs are held to a completed final search
  over their exact finding set, and a lost non-search follow-up is flagged in every run.
