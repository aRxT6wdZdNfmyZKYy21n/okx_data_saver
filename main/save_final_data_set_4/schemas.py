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


class Base(AsyncAttrs, DeclarativeBase):
    pass


class OKXCandle1ms(Base):
    __tablename__ = 'okx_candle_1ms'
    __table_args__ = (
        PrimaryKeyConstraint(
            'symbol_id',
            'ts_ms',
        ),
    )

    symbol_id: Mapped[SymbolId] = Column(
        Enum(
            SymbolId,
        ),
    )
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