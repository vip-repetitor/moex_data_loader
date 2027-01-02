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


def test_session_verify_never_sslcontext(monkeypatch: pytest.MonkeyPatch) -> None:
    """Регрессия run#13: verify для requests — путь/True, не SSLContext (stat: not SSLContext).

    Явный ssl_context без MOEX_ISS_CA -> Session неприменима, urllib-fallback (_session None);
    с MOEX_ISS_CA -> _verify равен пути bundle, сессия создана.
    """
    import ssl as _ssl
    monkeypatch.delenv("MOEX_ISS_CA", raising=False)
    monkeypatch.delenv("MOEX_ISS_NO_SESSION", raising=False)
    client = m.ISSClient(ssl_context=_ssl.create_default_context())
    assert client._session is None
    monkeypatch.setenv("MOEX_ISS_CA", "/etc/ssl/certs/ca-certificates.crt")
    client2 = m.ISSClient()
    if m.requests is not None:
        assert client2._session is not None
        assert client2._verify == "/etc/ssl/certs/ca-certificates.crt"


def test_selftest_smoke() -> None:
    """Полный офлайн selftest коллектора на фейковом ISS."""
    m.selftest()


def test_window_breaker_intermittent_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Окно breaker'а: редкий успех не сбрасывает защиту (F,F,OK,F -> trip), дальше fail-fast."""
    seq = iter(["fail", "fail", "ok", "fail"])
    calls = {"n": 0}

    def fetch(url: str):
        """Заглушка транспорта: сценарий fail/fail/ok/fail, считаем вызовы."""
        calls["n"] += 1
        if next(seq) == "ok":
            return 200, {}, b"{}"
        raise m.urllib.error.URLError("timed out")

    client = m.ISSClient(min_interval=0.0, retries=1, circuit_failures=3, timeout=1)
    client._fetch = fetch  # type: ignore[method-assign]
    monkeypatch.setattr(m.time, "sleep", lambda *_a: None)
    for _ in range(2):
        with pytest.raises(RuntimeError):
            client.get_json("engines")
    assert client.get_json("engines") == {}          # редкий успех окно не сбрасывает
    with pytest.raises(m.ISSBlockedError):
        client.get_json("engines")                   # третий провал в окне -> trip
    assert calls["n"] == 4
    with pytest.raises(m.ISSBlockedError):
        client.get_json("engines")                   # fail-fast без сети
    assert calls["n"] == 4


def test_page_limit_sent_to_paginated() -> None:
    """--page-limit=500: пагинация шлёт limit=500 и склеивает страницы по cursor TOTAL."""
    import json as _json
    seen: list[str] = []

    def fetch(url: str):
        """Фейковый транспорт: одна страница с cursor TOTAL=1, запоминаем URL."""
        seen.append(url)
        body = {"history": {"columns": ["A"], "data": [[1]]},
                "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 500]]}}
        return 200, {}, _json.dumps(body).encode()

    client = m.ISSClient(min_interval=0.0, retries=1, timeout=1, page_limit=500)
    client._fetch = fetch  # type: ignore[method-assign]
    out = client.get_paginated("history/engines/futures/markets/forts/securities", {"date": "2025-06-02"})
    assert "limit=500" in seen[0], seen
    assert out["history"]["data"] == [[1]]


def test_skip_existing_helpers(tmp_path: Path) -> None:
    """--skip-existing: дата считается собранной, только когда все партиции на месте."""
    def touch(rel: str) -> None:
        """Создаёт непустой фейковый файл партиции."""
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x")

    for asset in ("Si", "RI"):
        touch(f"futures_snapshot/date=2025-06-02/{asset}/_{asset}.parquet")
    assert m._date_fully_collected(tmp_path, "2025-06-02", ["futures"], ["Si", "RI"], ["Si", "RI", "Eu"]) is True
    assert m._date_fully_collected(tmp_path, "2025-06-02", ["futures", "rates_implied"], ["Si", "RI"], ["Si", "RI"]) is False
    touch("rates_implied/date=2025-06-02/all.parquet")
    assert m._date_fully_collected(tmp_path, "2025-06-02", ["futures", "rates_implied"], ["Si", "RI"], ["Si", "RI"]) is True
    assert m._date_fully_collected(tmp_path, "2025-06-03", ["futures"], ["Si", "RI"], ["Si", "RI"]) is False


class _SpotStub:
    """Фейковый клиент для collect_spot_history: первый кандидат падает, второй отдаёт
    «всю историю» (как ?date= на одиночной бумаге в run#16) — фильтр по TRADEDATE обязан
    оставить только запрошенный день."""

    def __init__(self):
        self.calls = []

    def get_paginated(self, path, params=None, prefer=None, retries=None):
        self.calls.append((path, params))
        if params and "from" in params:
            raise RuntimeError("dead candidate")
        return {"history": {"columns": ["TRADEDATE", "OPEN", "HIGH", "LOW", "CLOSE", "VOLUME", "NUMTRADES"],
                            "data": [["2025-06-01", 80.0, 81.0, 79.0, 80.5, 100, 5],
                                     ["2025-06-02", 82.0, 83.0, 81.0, 82.5, 200, 7],
                                     ["2025-06-03", 84.0, 85.0, 83.0, 84.5, 300, 9]]}}


def test_spot_history_filters_tradedate_and_falls_through():
    import moex_ivs_collector as mc
    stub = _SpotStub()
    cfg = {"spot_sources": [{"ticker": "USDRUBF", "paths": [
        "history/engines/futures/markets/forts/securities/USDRUBF?from={d}&till={d}",
        "history/engines/futures/markets/forts/securities/USDRUBF?date={d}"]}]}
    out = mc.collect_spot_history(stub, "2025-06-02", cfg)
    assert len(out) == 1
    row = out.iloc[0]
    assert row["ticker"] == "USDRUBF" and row["trade_date"] == "2025-06-02"
    assert row["close"] == 82.5 and row["volume"] == 200
    assert stub.calls[0][1] == {"from": "2025-06-02", "till": "2025-06-02"}
    assert stub.calls[1][1] == {"date": "2025-06-02"}


class _DirStub:
    """Фейковый клиент справочников: get_json всегда падает заданным исключением."""

    def __init__(self, exc):
        self.exc = exc

    def get_json(self, path, params=None, retries=None):
        raise self.exc


def test_directory_loaders_propagate_blocked_error():
    import pytest

    import moex_ivs_collector as mc
    blocked = mc.ISSBlockedError("троттлинг: тест")
    with pytest.raises(mc.ISSBlockedError):
        mc.load_board_directory(_DirStub(blocked), "engines/futures/markets/forts/boards")
    with pytest.raises(mc.ISSBlockedError):
        mc.load_series_directory(_DirStub(blocked), ["Si"])
    # Обычная сетевая ошибка по-прежнему деградирует в пустой справочник (не падаем).
    assert mc.load_board_directory(_DirStub(RuntimeError("boom")), "x").empty


def test_breaker_window_holds_configured_failures() -> None:
    """--circuit-failures=12: окно deque обязано вместить порог (иначе breaker недостижим)."""
    client = m.ISSClient(min_interval=0.0, retries=1, circuit_failures=12, timeout=1)
    for _ in range(11):
        client._note_failure("x", RuntimeError("boom"))
    with pytest.raises(m.ISSBlockedError):
        client._note_failure("x", RuntimeError("boom"))


class _SpotEmptyStub:
    """Первый кандидат spot отвечает валидным, но ПУСТЫМ history (класс selt, run#15):
    сборщик обязан перейти к следующему кандидату, а не считать это успехом."""

    def __init__(self):
        self.calls = []

    def get_paginated(self, path, params=None, prefer=None, retries=None):
        self.calls.append(path)
        if len(self.calls) == 1:
            return {"history": {"columns": ["TRADEDATE", "OPEN", "HIGH", "LOW", "CLOSE"],
                                "data": []}}
        return {"history": {"columns": ["TRADEDATE", "OPEN", "HIGH", "LOW", "CLOSE", "VOLUME", "NUMTRADES"],
                            "data": [["2025-06-02", 82.0, 83.0, 81.0, 82.5, 200, 7]]}}


def test_spot_empty_candidate_falls_through() -> None:
    """Пустой-но-валидный ответ первого кандидата spot не блокирует второй."""
    stub = _SpotEmptyStub()
    cfg = {"spot_sources": [{"ticker": "USDRUBF", "paths": [
        "history/engines/currency/markets/selt/securities/USDRUBF?date={d}",
        "history/engines/futures/markets/forts/securities/USDRUBF?from={d}&till={d}"]}]}
    out = m.collect_spot_history(stub, "2025-06-02", cfg)
    assert len(stub.calls) == 2
    assert len(out) == 1 and out.iloc[0]["close"] == 82.5


def test_live_daemon_survives_transient_runtime_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Демон переживает RuntimeError исчерпания ретраев ниже порога breaker'а: кулдаун и следующий цикл."""
    import types
    calls = {"n": 0}

    def flaky(client, args, config):
        """Первый срез — транспортный RuntimeError, второй — успех."""
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("ISS недоступен после 5 попыток: тест")

    monkeypatch.setattr(m, "_live_snapshot_once", flaky)
    monkeypatch.setattr(m, "BLOCK_COOLDOWN_S", 0)
    args = types.SimpleNamespace(out=str(tmp_path), live_interval_s=0, live_cycles=2)
    m._live_daemon(m.ISSClient(min_interval=0.0, timeout=1), args, {})
    assert calls["n"] == 2


def test_session_uses_split_connect_read_timeout() -> None:
    """Session.get получает timeout=(connect 5 c, read 30 c): мёртвый канал ловится за ~5 с, не за 30."""
    seen: dict = {}

    class _Resp:
        """Минимальный ответ фейковой сессии."""
        status_code = 200
        headers: dict = {}
        content = b"{}"

    class _FakeSession:
        """Фейковая requests.Session: запоминает kwargs вызова get."""

        def get(self, url, timeout=None, verify=None):
            """Возвращает успешный пустой JSON и запоминает таймаут."""
            seen["timeout"] = timeout
            return _Resp()

    client = m.ISSClient(min_interval=0.0, retries=1, timeout=30)
    client._session = _FakeSession()  # type: ignore[method-assign]
    assert client.get_json("engines") == {}
    assert seen["timeout"] == (5, 30)


def test_spot_sources_have_sndx_board_candidates() -> None:
    """Индексы IMOEX/RTSI: в кандидатах есть boards/SNDX (документированный паттерн ISS)."""
    paths = [p for s in m.SPOT_SOURCES for p in s.get("paths", [])]
    assert any("boards/SNDX/securities/IMOEX" in p for p in paths)
    assert any("boards/SNDX/securities/RTSI" in p for p in paths)
