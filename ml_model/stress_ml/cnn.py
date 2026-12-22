"""A small 1D-CNN on raw signal windows (PyTorch).

Architecture (about 30k parameters, trains on CPU):

    Conv1d(5->32, k=5) - BatchNorm - ReLU - MaxPool(2)
    Conv1d(32->64, k=5) - BatchNorm - ReLU - MaxPool(2)
    Conv1d(64->64, k=3) - BatchNorm - ReLU
    Global average pool - Dropout(0.3) - Linear(64->3)

Inputs are standardised per channel with statistics from the training fold
only. Class imbalance is handled with inverse-frequency class weights in the
cross-entropy loss, mirroring class_weight='balanced' in the tree models.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np


@dataclass
class CNNConfig:
    epochs: int = 15
    batch_size: int = 128
    lr: float = 1e-3
    weight_decay: float = 1e-4
    seed: int = 42
    n_classes: int = 3


def _model(in_channels: int, n_classes: int):
    import torch.nn as nn

    return nn.Sequential(
        nn.Conv1d(in_channels, 32, 5, padding=2), nn.BatchNorm1d(32), nn.ReLU(), nn.MaxPool1d(2),
        nn.Conv1d(32, 64, 5, padding=2), nn.BatchNorm1d(64), nn.ReLU(), nn.MaxPool1d(2),
        nn.Conv1d(64, 64, 3, padding=1), nn.BatchNorm1d(64), nn.ReLU(),
        nn.AdaptiveAvgPool1d(1), nn.Flatten(), nn.Dropout(0.3), nn.Linear(64, n_classes),
    )


class CNNClassifier:
    def __init__(self, cfg: CNNConfig | None = None):
        self.cfg = cfg if cfg is not None else CNNConfig()

    def fit(self, x: np.ndarray, y: np.ndarray) -> "CNNClassifier":
        import torch

        torch.manual_seed(self.cfg.seed)
        rng = np.random.default_rng(self.cfg.seed)
        self.mean_ = x.mean(axis=(0, 2), keepdims=True)
        self.std_ = x.std(axis=(0, 2), keepdims=True) + 1e-6
        xt = torch.from_numpy(((x - self.mean_) / self.std_).astype(np.float32))
        yt = torch.from_numpy(y.astype(np.int64))

        counts = np.bincount(y, minlength=self.cfg.n_classes).astype(np.float64)
        weights = np.where(counts > 0, len(y) / (self.cfg.n_classes * np.maximum(counts, 1)), 0.0)
        loss_fn = torch.nn.CrossEntropyLoss(weight=torch.tensor(weights, dtype=torch.float32))

        self.net_ = _model(x.shape[1], self.cfg.n_classes)
        opt = torch.optim.AdamW(self.net_.parameters(), lr=self.cfg.lr, weight_decay=self.cfg.weight_decay)
        sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=self.cfg.epochs)
        self.net_.train()
        for _ in range(self.cfg.epochs):
            order = rng.permutation(len(xt))
            for i in range(0, len(order), self.cfg.batch_size):
                idx = torch.from_numpy(order[i:i + self.cfg.batch_size])
                if len(idx) < 2:  # BatchNorm needs more than one sample
                    continue
                opt.zero_grad()
                loss = loss_fn(self.net_(xt[idx]), yt[idx])
                loss.backward()
                opt.step()
            sched.step()
        return self

    def predict_proba(self, x: np.ndarray) -> np.ndarray:
        import torch

        self.net_.eval()
        xt = torch.from_numpy(((x - self.mean_) / self.std_).astype(np.float32))
        out = []
        with torch.no_grad():
            for i in range(0, len(xt), 1024):
                out.append(torch.softmax(self.net_(xt[i:i + 1024]), dim=1).numpy())
        return np.concatenate(out)

    def predict(self, x: np.ndarray) -> np.ndarray:
        return self.predict_proba(x).argmax(axis=1)

    def n_parameters(self) -> int:
        return sum(p.numel() for p in self.net_.parameters())
