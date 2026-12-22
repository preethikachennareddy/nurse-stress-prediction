# Served models

The prediction API serves `models/champion/` and shadow-scores `models/challenger/`
(mounted read-only at `/models` in docker compose). Both are installed by
`scripts/promote_model.py` from the MLflow registry and are not committed.

With no `champion/` here, the API serves the model baked into its image
(`ml_model/artifacts/`). The API checks for changes every `MODEL_RELOAD_S` seconds (5 by
default) and swaps a new model in without a restart, unless its window size or features
differ from the model it started with.
