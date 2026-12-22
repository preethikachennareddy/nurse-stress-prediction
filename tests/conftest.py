import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Never pick up a model a developer promoted into models/ locally.
os.environ.setdefault("MODEL_STORE", os.path.join(ROOT, "tests", "no-model-store"))
for p in (ROOT, os.path.join(ROOT, "ml_model"), os.path.join(ROOT, "data")):
    if p not in sys.path:
        sys.path.insert(0, p)
