# 0003. Every model result is on nurses the model never saw

**Status:** accepted

## Context

The dataset has a small number of nurses, each with many hours of highly autocorrelated
32 Hz data. A random row split puts near-identical neighbouring windows in train and
test, so it measures memorisation of a person, not generalisation to a new one. The
previous version of this project evaluated that way. A hospital deploying this will run
it on nurses who were not in the training data.

## Decision

- All reported metrics use leave-one-nurse-out cross-validation (`--folds` switches to
  `GroupKFold` by nurse for faster runs).
- Anything else fitted from data is nested inside the same split, never fitted on the
  nurse being scored: calibration (`stress_ml/calibration.py`) and the alert threshold
  and K (`stress_ml/alerts.py`).
- Anything that uses a nurse's own history (personalised baselines,
  `stress_ml/baseline.py`) uses only data from before the window being scored.
- Decision rules (for example "adopt baselines only if macro-F1 improves by at least
  0.01") are written in code before the real run.

## Alternatives considered

- **Random or time-based split within each nurse.** Higher numbers, wrong question.
- **A fixed train/test split of nurses.** Fewer models to train, but with this few nurses
  the result depends heavily on which nurses land in the test set.

## Consequences

- Numbers are lower than a random split would give, and vary across nurses. The report
  shows macro-F1 per held-out nurse (`figures/per_nurse_f1.svg`), not just the mean.
- Training is slower: one model per held-out nurse, plus nested fits.
