import pickle
import os
import sys

import numpy as np

from dataclasses import dataclass, field
from learning.constants import *

@dataclass
class Committee:
    S_SEND_OPT: np.uint64
    S_SEND_REC: np.uint64
    S_ECHO_OPT: np.uint64
    S_ECHO_REC: np.uint64
    S_Q_ECHO_OPT: np.uint64
    S_Q_ECHO_REC: np.uint64

    def __str__(self):
        return (
            f"{self.S_SEND_OPT:064b}, "
            f"{self.S_SEND_REC:064b}, "
            f"{self.S_ECHO_OPT:064b}, "
            f"{self.S_ECHO_REC:064b}, "
            f"{self.S_Q_ECHO_OPT:064b}, "
            f"{self.S_Q_ECHO_REC:064b}"
        )


@dataclass
class DriftState:
    processed_epochs: set = field(default_factory=set)
    last_drift_epoch_per_process: dict = field(default_factory=dict) # process_id -> last drift epoch
    last_drift_signal: str | None = None   # "latency"

    @classmethod
    def load(cls, learning_dir: str) -> "DriftState":
        candidates = [
            os.path.join(learning_dir, DRIFT_STATE_FILE),
            os.path.join(learning_dir, DRIFT_LEGACY_STATE_FILE),
        ]
        for path in candidates:
            if not os.path.exists(path):
                continue
            try:
                with open(path, "rb") as fh:
                    state = pickle.load(fh)
                if isinstance(state, cls):
                    return state
                if hasattr(state, "processed_epochs"):
                    return cls(
                        processed_epochs=set(state.processed_epochs),
                        last_drift_epoch_per_process=getattr(state, "last_drift_epoch_per_process", {}),
                        last_drift_signal=getattr(state, "last_drift_signal", None),
                    )
                raise TypeError(f"unexpected drift state type: {type(state)}")
            except Exception as e:
                print(f"[drift] could not load {path} ({e}); trying next",
                      file=sys.stderr)
        return cls()

    def save(self, path: str) -> None:
        tmp = path + ".tmp"
        with open(tmp, "wb") as fh:
            pickle.dump(self, fh)
        os.replace(tmp, path)


@dataclass
class LearningArguments:
    n: int
    f: int
    learning_dir: str
    window_size: int
    seed: int
    drift_detection: bool
    rng: np.random.Generator
    drift_state: DriftState | None
    drift_state_path: str | None
    bootstrapping_threshold: int = 5
    exploration_prob: float = 0.03


@dataclass
class PerformanceObservation:
    observer: int
    latency_ms: float
    s_send_opt: np.uint64
    s_send_rec: np.uint64
    s_echo_opt: np.uint64
    s_echo_rec: np.uint64
    s_q_echo_opt: np.uint64
    s_q_echo_rec: np.uint64