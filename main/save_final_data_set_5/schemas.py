from decimal import (
    Decimal,
)

from sqlalchemy import (
    BigInteger,
    Column,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
)
from sqlalchemy.ext.asyncio import (
    AsyncAttrs,
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
)
from sqlalchemy.types import (
    Enum,
)

from enumerations import (
    SymbolId,
)

from main.save_final_data_set_4.schemas import (
    OKXCandle1ms,
)


class Base(AsyncAttrs, DeclarativeBase):
    pass


class _CandleRowBase(Base):
    __abstract__ = True

    symbol_id: Mapped[SymbolId] = Column(Enum(SymbolId))
    ts_ms: Mapped[int] = Column(BigInteger)
    buy_quantity: Mapped[Decimal] = Column(Numeric)
    buy_trades_count: Mapped[int] = Column(BigInteger)
    buy_volume: Mapped[Decimal] = Column(Numeric)
    sell_quantity: Mapped[Decimal] = Column(Numeric)
    sell_trades_count: Mapped[int] = Column(BigInteger)
    sell_volume: Mapped[Decimal] = Column(Numeric)
    open_price: Mapped[Decimal] = Column(Numeric)
    high_price: Mapped[Decimal] = Column(Numeric)
    low_price: Mapped[Decimal] = Column(Numeric)
    close_price: Mapped[Decimal] = Column(Numeric)
    start_trade_id: Mapped[int] = Column(BigInteger)
    end_trade_id: Mapped[int] = Column(BigInteger)

    weekday: Mapped[int] = Column(Integer)
    day_of_month: Mapped[int] = Column(Integer)
    month: Mapped[int] = Column(Integer)
    year: Mapped[int] = Column(Integer)


class OKXCandle10ms(_CandleRowBase):
    __tablename__ = 'okx_candle_10ms'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle100ms(_CandleRowBase):
    __tablename__ = 'okx_candle_100ms'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle1s(_CandleRowBase):
    __tablename__ = 'okx_candle_1s'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle30s(_CandleRowBase):
    __tablename__ = 'okx_candle_30s'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle1m(_CandleRowBase):
    __tablename__ = 'okx_candle_1m'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle30m(_CandleRowBase):
    __tablename__ = 'okx_candle_30m'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle1h(_CandleRowBase):
    __tablename__ = 'okx_candle_1h'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle6h(_CandleRowBase):
    __tablename__ = 'okx_candle_6h'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle12h(_CandleRowBase):
    __tablename__ = 'okx_candle_12h'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


class OKXCandle1d(_CandleRowBase):
    __tablename__ = 'okx_candle_1d'
    __table_args__ = (PrimaryKeyConstraint('symbol_id', 'ts_ms'),)


__all__ = (
    'OKXCandle1ms',
    'OKXCandle10ms',
    'OKXCandle100ms',
    'OKXCandle1s',
    'OKXCandle30s',
    'OKXCandle1m',
    'OKXCandle30m',
    'OKXCandle1h',
    'OKXCandle6h',
    'OKXCandle12h',
    'OKXCandle1d',
    'Base',
)