"""Atomic unit tests for symbol normalization (`common.mapper`)."""

import pytest

from common.mapper import normalize_symbol


@pytest.mark.parametrize(
    ("exchange_id", "raw_symbol", "expected"),
    [
        ("kraken", "XBT/USDT", "BTC/USDT"),
        ("kraken", "XDG/USDT", "DOGE/USDT"),
        ("KRAKEN", "XBT/USD", "BTC/USD"),
        ("gate", "BCC/USDT", "BCH/USDT"),
        ("gate", "BCHSV/USDT", "BSV/USDT"),
        ("poloniex", "STR/USDT", "XLM/USDT"),
    ],
)
def test_normalize_symbol_known_exchange_alias_maps_to_canonical(
    exchange_id: str,
    raw_symbol: str,
    expected: str,
) -> None:
    # Arrange & Act
    actual = normalize_symbol(raw_symbol, exchange_id)

    # Assert
    assert actual == expected


@pytest.mark.parametrize(
    ("exchange_id", "raw_symbol"),
    [
        ("binance", "BTC/USDT"),
        ("bybit", "ETH/USDT"),
        ("okx", "SOL/USDT"),
        ("unknown_exchange", "XBT/USDT"),
    ],
)
def test_normalize_symbol_unmapped_pair_returns_unchanged(
    exchange_id: str,
    raw_symbol: str,
) -> None:
    # Arrange & Act
    actual = normalize_symbol(raw_symbol, exchange_id)

    # Assert
    assert actual == raw_symbol


@pytest.mark.parametrize("raw_symbol", ["BTCUSDT", "", "BTC/USDT/PERP"])
def test_normalize_symbol_malformed_symbol_returns_original(raw_symbol: str) -> None:
    # Arrange & Act
    actual = normalize_symbol(raw_symbol, "kraken")

    # Assert
    assert actual == raw_symbol
