# 0004. Serve LightGBM on running-sum window features, not the CNN

**Status:** accepted

## Context

A 1D CNN on raw signals was tried as an offline comparison. To serve it, Flink would
have to buffer every raw event of every open window (30 s × 32 Hz × 6 signals per nurse,
times allowed lateness), and checkpoint all of it.

## Decision

Window features are statistics that Flink can maintain in O(1) state per window: counts,
sums, sums of squares, min/max of each signal (`StressWindowAggregator`), turned into
mean/std/range at window close. LightGBM is trained on exactly those features (the same
definitions in `stress_ml/features.py`, checked by `FeatureParityTest`).

## Alternatives considered

- **Serve the CNN.** Needs the raw-window buffer in state and a heavier model server, for
  a gain that has not been shown on held-out nurses.
- **Richer features (spectral, HRV).** They need the raw buffer too. They would be the next
  experiment if the held-out results justify the state cost.

## Consequences

- Small, cheap state, so fast checkpoints and recovery.
- The feature set is limited to what running sums can express. Some signal (frequency
  content, beat-to-beat variability) is out of reach by design.
