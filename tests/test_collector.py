"""Юнит- и интеграционные тесты сборщика (pytest, без сети).

Основная масса проверок живёт в офлайн-selftest коллектора (`--selftest`) —
здесь быстрые точечные тесты ключевых контрактов: парсеры кодов FORTS,
Black-76/solve_iv, семантика rates_implied (KK/RR/RF), жадные флаги,
Retry-After/circuit breaker, live-демон. Сеть не используется.
"""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import moex_ivs_collector as m  # noqa: E402


def test_parse_future_code_cases() -> None:
    """Реальные SECID фьючерсов: актив и дата экспирации из кода (месяц-буква + год)."""
    cases = [("RIH6", "RI", "2026-03-31", "2026-01-05"), ("SiZ4", "Si", "2024-12-31", "2024-06-03"),
             ("GMKR6", "GMKR", None, "2026-01-05"), ("BRJ6", "BR", "2026-04-30", "2026-01-05"),
             ("SiH6_2016", "Si", "2016-03-31", "2016-01-01")]
    for code, asset, exp, ref in cases:
        asset_got, exp_got = m.parse_future_code(code, ref)
        assert asset_got == asset, code
        assert exp_got == exp, code


def test_parse_option_code_short_format() -> None:
    """Краткий формат опциона FORTS: {актив}{страйк}[K]{C/P-месяц}{год}."""
    o = m.parse_option_code("Si72500BC4", "2024-01-15")
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("Si", "CALL", 72500.0)


def test_black76_put_call_parity() -> None:
    """Put-call parity Black-76 (без ставки дисконта): C - P = F - K."""
    call = m.black_price(100.0, 90.0, 0.5, 0.2, True)
    put = m.black_price(100.0, 90.0, 0.5, 0.2, False)
    assert call - put == pytest.approx(10.0, abs=1e-9)


def test_solve_iv_roundtrip() -> None:
    """solve_iv обращает black_price: заданная sigma восстанавливается из премии."""
    price = m.black_price(80000.0, 80000.0, 0.05, 0.25, True)
    iv = m.solve_iv(price, 80000.0, 80000.0, 0.05, True)
    assert iv is not None and iv == pytest.approx(0.25, abs=1e-3)


def test_retry_after_parser() -> None:
    """Retry-After: секунды, HTTP-дата, мусор и потолок 900 с."""
    assert m._parse_retry_after("120") == 120.0
    assert m._parse_retry_after("999999") == m.RETRY_AFTER_CAP_S
    assert m._parse_retry_after("") is None
    assert m._parse_retry_after("мусор") is None
    future = (datetime.now(timezone.utc) + timedelta(seconds=300)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    ra = m._parse_retry_after(future)
    assert ra is not None and 250 < ra <= 300


def test_backoff_jitter_bounds() -> None:
    """Бэкофф: Retry-After дословно; без него — полный джиттер в вилке [0, cap]."""
    assert m.ISSClient._backoff_wait(0, 42.0) == 42.0
    for attempt in range(6):
        for _ in range(20):
            w = m.ISSClient._backoff_wait(attempt, None)
            assert 0.0 <= w <= min(m.RETRY_CAP_S, m.RETRY_BASE_S * 2 ** attempt)


def test_circuit_breaker_fail_fast(monkeypatch: pytest.MonkeyPatch) -> None:
    """3 подряд недоступных запроса -> ISSBlockedError; дальше — fail-fast без сети."""
    calls = {"n": 0}

    def boom(url: str):
        """Заглушка транспорта: всегда сетевой таймаут."""
        calls["n"] += 1
        raise m.urllib.error.URLError("timed out")

    client = m.ISSClient(min_interval=0.0, retries=2, circuit_failures=3, timeout=1)
    client._fetch = boom  # type: ignore[method-assign]
    monkeypatch.setattr(m.time, "sleep", lambda *_a: None)
    for _ in range(2):
        with pytest.raises(RuntimeError):
            client.get_json("engines")
    with pytest.raises(m.ISSBlockedError):
        client.get_json("engines")
    assert calls["n"] == 6
    with pytest.raises(m.ISSBlockedError):
        client.get_json("engines")
    assert calls["n"] == 6  # в сеть больше не ходили


def _fut_row(secid, settle, exp, vol=10, oi=100, ntr=2):
    """Минимальная строка фьючерса для тестов rates_implied."""
    return {"trade_date": "2025-06-02", "secid": secid, "shortname": secid,
            "settle_price": settle, "volume_today": vol, "num_trades": ntr,
            "open_positions": oi, "expiration_date": exp, "last_trade_date": exp}


def test_rates_implied_semantics() -> None:
    """KK: implied=settle (пункты=%); RR: 100-settle; RF: прямой ставки нет (NaN); эпохи проставлены."""
    raw = pd.DataFrame([
        _fut_row("KKZ6", 13.5, "2026-12-31"),
        _fut_row("RRF6", 92.0, "2026-01-31", vol=0, ntr=0),
        _fut_row("RFZ6", 4.6, "2026-12-31"),
    ])
    fut = m._finalize_futures(m.apply_liquidity_filters(raw, {}))
    rates = pd.DataFrame([{"trade_date": "2025-06-02", "key_rate": 16.0, "ruonia": 15.5}])
    out = m.collect_rates_implied(fut, rates, {}, {})
    by = out.set_index("secid")
    assert by.loc["KKZ6", "implied_rate"] == pytest.approx(13.5)
    assert by.loc["RRF6", "implied_rate"] == pytest.approx(8.0)
    assert pd.isna(by.loc["RFZ6", "implied_rate"])
    assert str(by.loc["KKZ6", "history_epoch"]).startswith("keyrate")
    assert str(by.loc["RRF6", "history_epoch"]).startswith("ruonia_average")
    assert str(by.loc["RFZ6", "history_epoch"]).startswith("ruonia_index")


def test_greedy_flags_zero_volume() -> None:
    """Жадный режим: нулевой объём/OI не удаляют строку, а ставят флаги состояния."""
    df = pd.DataFrame([{"secid": "Si1", "volume_today": 0, "num_trades": 0, "open_positions": 0,
                        "underlying_asset": "Si", "strike": 80000.0, "settle_price": 100.0}])
    out = m._ensure_greedy_flags(m.apply_liquidity_filters(df, {}))
    row = out.iloc[0]
    assert bool(row["has_trades"]) is False
    assert bool(row["oi_zero"]) is True
    assert bool(row["is_liquid"]) is False


def test_live_state_roundtrip(tmp_path: Path) -> None:
    """Состояние live-демона: атомарная запись/чтение, битый файл не роняет чтение."""
    m._live_state_write(tmp_path, {"last_cycle_ts": 123.5, "blocks": 2})
    assert m._live_state_read(tmp_path) == {"last_cycle_ts": 123.5, "blocks": 2}
    (tmp_path / ".live_state.json").write_text("битый json", encoding="utf-8")
    assert m._live_state_read(tmp_path) == {}


def test_selftest_smoke() -> None:
    """Полный офлайн selftest коллектора на фейковом ISS."""
    m.selftest()
