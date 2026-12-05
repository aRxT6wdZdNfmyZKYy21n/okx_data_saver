"""Состояние каскада ds5 между subprocess-батчами."""

from __future__ import annotations

import pickle
from dataclasses import (
    dataclass,
)
from pathlib import (
    Path,
)

from enumerations import (
    SymbolId,
)
from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
)

_STATE_DIR = Path('logs') / 'ds5_subprocess_state'


@dataclass
class Ds5CascadeBatchState:
    resume_after_source_ts_ms: int | None
    pending_bucket: CandleAccumulator | None
    batches_done: int


def _state_path(symbol_id: SymbolId, target_tablename: str) -> Path:
    return _STATE_DIR / f'{symbol_id.name}_{target_tablename}.pkl'


def save_ds5_cascade_state(
        symbol_id: SymbolId,
        target_tablename: str,
        state: Ds5CascadeBatchState,
) -> None:
    _STATE_DIR.mkdir(parents=True, exist_ok=True)
    path = _state_path(symbol_id, target_tablename)
    with path.open('wb') as handle:
        pickle.dump(state, handle, protocol=pickle.HIGHEST_PROTOCOL)


def load_ds5_cascade_state(
        symbol_id: SymbolId,
        target_tablename: str,
) -> Ds5CascadeBatchState | None:
    path = _state_path(symbol_id, target_tablename)
    if not path.is_file():
        return None
    with path.open('rb') as handle:
        state = pickle.load(handle)
    path.unlink()
    return state


def discard_ds5_cascade_state(
        symbol_id: SymbolId,
        target_tablename: str,
) -> None:
    path = _state_path(symbol_id, target_tablename)
    path.unlink(missing_ok=True)


def discard_all_ds5_cascade_state(symbol_id: SymbolId) -> None:
    if not _STATE_DIR.is_dir():
        return
    prefix = f'{symbol_id.name}_'
    for path in _STATE_DIR.glob(f'{prefix}*.pkl'):
        path.unlink(missing_ok=True)