"""Phalanx evals: the single-agent baseline and the eval harness.

Nothing here makes a real model call. The baseline and the matrix run on the scripted model, and
the scaling curve measures coordination only, so it costs nothing. The real swarm-vs-baseline and
model-ablation matrices are built here too, but they default to scripted and are gated by the
session budget ledger in ``scripts/run.py``; the lead runs those, never this code on its own.
"""
