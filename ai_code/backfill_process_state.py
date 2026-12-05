"""
Снимок pending ms-buckets и max_trade_id cache между перезапусками backfill/repair.
"""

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
from main.save_final_data_set_4.progress import (
    old_era_max_trade_id_cache,
)
from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
)

_STATE_DIR = Path('logs') / 'backfill_subprocess_state'


@dataclass
class RestoredAggregationState:
    pending_ms_buckets: dict[int, CandleAccumulator]
    resume_trade_id: int | None
    previous_batch_signature: tuple[int | None, int, int] | None
    batches_done: int


def _state_path(symbol_id: SymbolId) -> Path:
    return _STATE_DIR / f'{symbol_id.name}.pkl'


def save_aggregation_state(
        symbol_id: SymbolId,
        *,
        pending_ms_buckets: dict[int, CandleAccumulator],
        resume_trade_id: int | None,
        previous_batch_signature: tuple[int | None, int, int] | None = None,
        batches_done: int = 0,
) -> None:
    _STATE_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        'pending_ms_buckets': pending_ms_buckets,
        'resume_trade_id': resume_trade_id,
        'max_trade_id_cache': dict(old_era_max_trade_id_cache(symbol_id)),
        'previous_batch_signature': previous_batch_signature,
        'batches_done': batches_done,
    }
    path = _state_path(symbol_id)
    with path.open('wb') as handle:
        pickle.dump(payload, handle, protocol=pickle.HIGHEST_PROTOCOL)


def load_aggregation_state(
        symbol_id: SymbolId,
) -> RestoredAggregationState | None:
    path = _state_path(symbol_id)
    if not path.is_file():
        return None
    with path.open('rb') as handle:
        payload = pickle.load(handle)
    path.unlink()
    cache = old_era_max_trade_id_cache(symbol_id)
    cache.clear()
    cache.update(payload['max_trade_id_cache'])
    return RestoredAggregationState(
        pending_ms_buckets=payload['pending_ms_buckets'],
        resume_trade_id=payload['resume_trade_id'],
        previous_batch_signature=payload.get('previous_batch_signature'),
        batches_done=int(payload.get('batches_done', 0)),
    )


def discard_aggregation_state(symbol_id: SymbolId) -> None:
    path = _state_path(symbol_id)
    path.unlink(missing_ok=True)