#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
moex_ivs_collector.py — сборщик EOD/live-данных с MOEX ISS для датасета DDPM-генератора IVS.
Схема полей: ddpm_ivs_dataset_spec.yaml (блоки tables, data_quality, calendar_reference).

Режимы работы:
  --mode eod   : исторические срезы по датам (история: SETTLEPRICE, VOLUME, NUMTRADES,
                 OPENPOSITION). bid/ask, IV и греки в истории ISS недоступны -> NaN;
                 IV пересчитывается собственным модулем в таблицу iv_snapshot (Black-76).
  --mode live  : текущий срез доски (bid/ask=BID/OFFER, теорцена прошлого клиринга
                 SETTLEPRICE_CLR, объём, OI) — запускать в фиксированное время
                 (18:30 мск, до вечернего клиринга 18:50-19:05) синхронно для опционов
                 и фьючерсов; фаза клиринга пишется в колонку snapshot_phase.

Примеры:
  python moex_ivs_collector.py --from 2025-06-02 --till 2025-06-30 --force
  python moex_ivs_collector.py --mode live --tables options,futures,iv
  python moex_ivs_collector.py --selftest          # офлайн-проверка без сети

Зависимости: pandas (обязательно), pyarrow (для parquet; иначе CSV), PyYAML (для конфига).
Сеть: не используется в selftest. Живые пути/колонки ISS с происхождением каждого —
в README (раздел «Подтверждённые эндпоинты ISS») и комментариях у констант путей ниже.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

try:
    import yaml
except ImportError:  # конфиг необязателен: есть встроенные значения по умолчанию
    yaml = None

try:
    import pandas as pd
except ImportError:
    sys.exit("Нужен pandas: pip install pandas")

try:
    import pyarrow  # noqa: F401
    HAS_PA = True
except ImportError:
    HAS_PA = False

log = logging.getLogger("moex_ivs")

ISS_BASE = "https://iss.moex.com/iss/"
MIN_INTERVAL_S = 0.7          # лимит ISS ~100 запросов/мин с одного IP
MAX_RETRIES = 5
PAGE_SIZE = 100               # стандартный шаг пагинации history-endpoint'ов
MSK = timezone(timedelta(hours=3), "MSK")   # фиксированный сдвиг МСК (без tzdata)

# ---------------------------------------------------------------------------
# Эндпоинты ISS. Происхождение (подробно — README, раздел 2):
# [П] подтверждён опубликованными зеркалами columns.json / боевыми коллекторами;
# [К] кандидат (паттерн рабочего пути), прямой проверки из песочницы не было.
# ---------------------------------------------------------------------------
# [П] история всей опционной доски за дату: history/engines/futures/markets/options/securities?date=
OPTIONS_HISTORY_PATH = "history/engines/futures/markets/options/securities"
# [П] история всех фьючерсов FORTS за дату
FUTURES_HISTORY_PATH = "history/engines/futures/markets/forts/securities"
# [П] справочник + marketdata опционов: engines/futures/markets/options/securities
#     iss.only=securities,marketdata; фильтр по активам — параметр assets=ASSETCODE
OPTIONS_BOARD_PATH = "engines/futures/markets/options/securities"
# [П] справочник + marketdata фьючерсов: тот же паттерн на рынке forts
FUTURES_BOARD_PATH = "engines/futures/markets/forts/securities"
# [П] справочник серий: statistics/engines/futures/markets/options/series?asset_code=
#     блок "series" (name, expiration_date, option_on_spot, is_traded, central_strike,
#     underlying_asset); параметр series_type=Q отфильтровывает квартальные серии [П]
SERIES_PATH = "statistics/engines/futures/markets/options/series"
# [П] история значений индекса без указания доски: history/engines/stock/markets/index/securities/<SECID>
INDEX_HISTORY_TMPL = "history/engines/stock/markets/index/securities/{secid}"
# RVI — индекс волатильности (код индекса RVI, методика MOEX a6322; история свободно
# отдаётся через ISS — см. README). Первый путь — подтверждённый паттерн индексов [П]/[К для RVI],
# остальные — fallback-кандидаты [К].
RVI_PATHS = [
    "history/engines/stock/markets/index/securities/RVI",
    "history/engines/stock/markets/index/boards/SNDX/securities/RVI",
]

# ---------------------------------------------------------------- константы предметной области
# Буквы месяцев фьючерсов FORTS: F=янв ... Z=дек (пропущены I, O, S, T, W, Y во избежание путаницы).
FUT_MONTH_LETTERS = dict(F=1, G=2, H=3, J=4, K=5, M=6,
                         N=7, Q=8, U=9, V=10, X=11, Z=12)
FUT_YEAR_DIGITS = {d: 2020 + d for d in range(10)}   # '0'->2020 ... '9'->2029

# Кодирование опционов FORTS (официальная страница MOEX «Спецификации кодов
# срочных контрактов», moex.com/a214): буква месяца A..X кодирует И месяц, И сторону:
# A-L = CALL с янв по дек, M-X = PUT с янв по дек.
OPT_MONTH_LETTERS = {chr(c): (c - ord("A")) % 12 + 1 for c in range(ord("A"), ord("X") + 1)}
# Буква типа расчётов K в кратком коде: B = фьючерс/американский/маржируемый,
# C = спот (акция, валюта)/европейский/премиальный, A = фьючерс/американский/уплата премии.
OPT_SETTLE_LETTER = {
    "B": ("margined_futures", "american"),
    "C": ("premium", "european"),
    "A": ("margined_futures", "american"),  # на фьючерс; дисконтирование в IV не учитываем (см. README)
}
# Каноникализация ASSETCODE <-> префикса SECID для связей опцион<->фьючерс.
# Наблюдалось в боевом коде: ASSETCODE опционов на индекс РТС = "RTS" при SECID-префиксе "RI";
# фьючерсы CNY торгуются как CR*, золото — GD*, фьючерсы Сбербанка — SR*, Газпрома — GZ*.
ASSET_ALIASES = {"RTS": "RI", "CNY": "CR", "GOLD": "GD", "SBRF": "SR", "GAZR": "GZ"}


def canonical_asset(code: Any) -> str | None:
    """ASSETCODE/префикс -> канонический префикс SECID (для джойнов опционов и фьючерсов)."""
    if code is None or (isinstance(code, float) and pd.isna(code)):
        return None
    s = str(code).strip()
    if not s:
        return None
    return ASSET_ALIASES.get(s.upper(), s)


FUT_RE = re.compile(r"^([A-Za-z]+?)([FGHJKMNQUVXZ])(\d)$")
FUT_RE_NO_MONTH = re.compile(r"^([A-Za-z]+?)(\d)$")
# Краткий код опциона FORTS: {префикс}{страйк}[K]{буква месяца A-X}{год-цифра}[недельная A-E][_YYYY]
OPT_FORTS_RE = re.compile(r"^([A-Za-z]+?)(\d+(?:[.,]\d+)?)([ABC])?([A-X])(\d)([A-E])?(?:_(\d{4}))?$")
# «Длинный» код (SHORTNAME премиальных/маржируемых): {БА}{P|M}{DDMMYY}{C|P}{E|A}{страйк}
OPT_FULL_RE = re.compile(r"^([A-Za-z0-9.\-]+?)([PM])(\d{2})(\d{2})(\d{2})([CP])([AE])(\d+(?:[.,]\d+)?)$")
# Устаревший формат с пробелом: {код фьючерса} {страйк}[K]{буква месяца}, напр. «GZRH6 25000BL»
OPT_SPACED_RE = re.compile(r"^([A-Za-z][A-Za-z0-9.\-]*?)\s+(\d+(?:[.,]\d+)?)\s*([ABC])?([A-X])$")
# Легаси: {контракт}.{CALL|PUT}, напр. RI170500.CALL (страйк в хвосте не надёжен)
OPT_LEGACY_RE = re.compile(r"^([A-Za-z0-9\-]+)\.(CALL|PUT)$")
# Кандидат каркаса {БА}{YYMMDD}{C|P}{страйк} (Si250805CA5): НИ одним источником не подтверждён,
# оставлен последним фолбэком на случай исторических кодов; реальный формат — OPT_FORTS_RE выше.
OPT_UNVERIFIED_RE = re.compile(r"^([A-Za-z]+?)(\d{6})([CP])[A-Z]?(\d+(?:[.,]\d+)?)$")

# Политика контрактов — только фолбэк, когда нет ни буквы K в SECID, ни справочника серий.
# margined_futures — маржируемый американский на фьючерс (Black-76 без дисконтирования);
# premium — премиальный европейский на спот (Black с дисконтирование по ставке).
CONTRACT_POLICY = {
    "Si":   ("margined_futures", "american"),
    "RI":   ("margined_futures", "american"),
    "CR":   ("margined_futures", "american"),
    "BR":   ("margined_futures", "american"),
    "GD":   ("margined_futures", "american"),
    "SR":   ("margined_futures", "american"),
    "GZ":   ("margined_futures", "american"),
}
DEFAULT_POLICY = ("margined_futures", "american")

# Условия (conditioning) — базовые активы. Пути: [П] для IMOEX (рабочий код из публикаций без
# доски), остальные — [К] стандартный паттерн с доской. Переопределяется YAML (spot_sources).
SPOT_SOURCES = [
    {"ticker": "IMOEX",   "path": "history/engines/stock/markets/index/securities/IMOEX"},
    {"ticker": "RTSI",    "path": "history/engines/stock/markets/index/boards/RTSI/securities/RTSI"},
    {"ticker": "USDRUBF", "path": "history/engines/forex/markets/currencies/boards/CETS/securities/USDRUBF"},
    {"ticker": "EURRUBF", "path": "history/engines/forex/markets/currencies/boards/CETS/securities/EURRUBF"},
    {"ticker": "CNYRUBF", "path": "history/engines/forex/markets/currencies/boards/CETS/securities/CNYRUBF"},
]

# Фильтры ликвидности из data_quality.filters (YAML-схема).
LIQUIDITY_DEFAULTS = {
    "min_num_trades": 1,
    "min_volume": 1,
    "min_open_interest": 0,
    "max_spread_frac": 0.5,          # спред к середине, доля
    "delta_min": 0.05,               # по модулю дельты, применяется только если дельта есть
    "delta_max": 0.95,
}
TENOR_DEFAULTS = {"near_drop_days": 7}   # серии с DTE <= порога помечаются is_near_expiry

# Клиринги срочного рынка (МСК): дневной 14:00–14:05, вечерний 18:50–19:05.
# Срез 18:30 — до вечернего клиринга: теорцена/IV ещё не пересчитаны вечерним клирингом.
DAY_CLEARING = ("14:00", "14:05")
EVE_CLEARING = ("18:50", "19:05")


def snapshot_phase(dt_msk: datetime) -> str:
    """Фаза относительно клирингов срочного рынка для live-среза (время МСК, naive или aware)."""
    t = dt_msk.strftime("%H:%M")
    if DAY_CLEARING[0] <= t < DAY_CLEARING[1]:
        return "day_clearing"
    if EVE_CLEARING[0] <= t < EVE_CLEARING[1]:
        return "evening_clearing"
    if t < "09:00":
        return "pre_open"
    if t < DAY_CLEARING[0]:
        return "morning_session"
    if t < EVE_CLEARING[0]:
        return "day_session_after_clearing"
    if t < "23:50":
        return "evening_session"
    return "night"


NUMERIC_OPTIONS = ["STRIKE", "best_bid", "best_ask", "last_price", "settle_price",
                   "theor_price", "iv_exchange", "delta", "gamma", "vega", "theta",
                   "underlying_settle_price"]
NUMERIC_FUTURES = ["best_bid", "best_ask", "last_price", "settle_price", "open", "high", "low", "close"]

OPTIONS_SCHEMA = [
    "trade_date", "secid", "shortname", "underlying_future", "underlying_asset",
    "callput", "strike", "expiration_date", "expiration_is_approx", "series_type",
    "contract_kind", "exercise_style",
    "best_bid", "best_ask", "last_price", "last_trade_time", "theor_price", "iv_exchange",
    "delta", "gamma", "vega", "theta", "num_trades", "volume_today", "open_positions",
    "settle_price", "underlying_settle_price", "snapshot_time", "snapshot_basis",
    "snapshot_phase", "era", "is_halted", "is_liquid", "iv_mismatch_flag", "dte", "is_near_expiry",
]
FUTURES_SCHEMA = ["trade_date", "secid", "shortname", "best_bid", "best_ask", "last_price",
                  "settle_price", "open", "high", "low", "close", "volume_today", "num_trades",
                  "open_positions", "expiration_date", "expiration_is_approx", "underlying_asset",
                  "snapshot_time", "snapshot_basis", "snapshot_phase", "era", "dte", "is_near_expiry"]


# ---------------------------------------------------------------- ISS-клиент
@dataclass
class ISSClient:
    base_url: str = ISS_BASE
    min_interval: float = MIN_INTERVAL_S
    timeout: int = 30
    retries: int = MAX_RETRIES
    ssl_context: Any = None        # напр. из MOEX_ISS_CA (российский корневой CA, см. README)
    _last_call: float = field(default=0.0, repr=False)

    def _throttle(self) -> None:
        now = time.monotonic()
        wait = self.min_interval - (now - self._last_call)
        if wait > 0:
            time.sleep(wait)
        self._last_call = time.monotonic()

    def get_json(self, path: str, params: dict | None = None, retries: int | None = None) -> dict:
        """GET одного эндпоинта ISS с ретраями, экспоненциальным бэкоффом и уважением к Retry-After."""
        retries = self.retries if retries is None else retries
        url = self.base_url + path.lstrip("/")
        if params:
            url += "?" + urllib.parse.urlencode(params)
        if not url.endswith((".json", ".xml", ".csv")) and "?" not in url:
            url += ".json"
        elif "?" not in url:
            url += ".json"
        last_err: Exception | None = None
        for attempt in range(retries):
            self._throttle()
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "ivs-collector/2.0"})
                with urllib.request.urlopen(req, timeout=self.timeout, context=self.ssl_context) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as e:
                # 429/5xx — ретраи с бэкоффом; прочие 4xx — ошибка запроса, без ретраев
                if e.code < 500 and e.code != 429:
                    raise
                last_err = e
                retry_after = e.headers.get("Retry-After") if e.headers else None
                try:
                    wait_s = float(retry_after) if retry_after else min(2 ** attempt, 30)
                except ValueError:
                    wait_s = min(2 ** attempt, 30)
            except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as e:
                last_err = e
                wait_s = min(2 ** attempt, 30)
            if attempt < retries - 1:
                log.debug("ISS %s: попытка %d неудачна (%s), пауза %.0f c", path, attempt + 1, last_err, wait_s)
                time.sleep(wait_s)
        raise RuntimeError(f"ISS недоступен после {retries} попыток: {url} ({last_err})")

    def get_paginated(self, path: str, params: dict | None = None,
                      prefer: list[str] | None = None) -> dict[str, list]:
        """Исторические эндпоинты отдают максимум 100 строк на страницу; склеиваем по cursor.

        Возвращает {имя_блока: {"columns": [...], "rows": [[...], ...]}}.
        """
        params = dict(params or {})
        start = 0
        cols: list[str] | None = None
        rows: list[list] = []
        block_name: str | None = None
        while True:
            params["start"] = start
            js = self.get_json(path, params)
            blocks = {k: v for k, v in js.items()
                      if isinstance(v, dict) and "columns" in v and isinstance(v.get("data"), list)}
            if prefer:
                ordered = [b for b in prefer if b in blocks] + [b for b in blocks if b not in prefer]
            else:
                ordered = list(blocks)
            if not ordered:
                return {}
            name = ordered[0]
            block = blocks[name]
            if block_name is None:
                block_name = name
            elif name != block_name:
                # блок с данными сменился между страницами — не склеиваем чужое
                log.warning("%s: блок данных сменился %s -> %s на start=%d, стоп", path, block_name, name, start)
                break
            bcols = block["columns"]
            if cols is None:
                cols = bcols
            elif bcols != cols:
                raise RuntimeError(f"Схема колонок изменилась между страницами: {path}")
            rows.extend(block["data"])
            if not block["data"]:
                break
            cursor = js.get(name + ".cursor", {})
            total = cursor.get("TOTAL")
            if total is not None and start + len(block["data"]) >= total:
                break
            if total is None and len(block["data"]) < PAGE_SIZE:
                break           # курсора нет, а страница короткая — дальше пусто
            start += len(block["data"])
        return {block_name: {"columns": cols or [], "rows": rows}}

    def try_paths(self, paths: list[str], params: dict | None = None,
                  prefer: list[str] | None = None) -> tuple[str | None, dict]:
        """Пробует эндпоинты-кандидаты по порядку; логирует итог по каждому (честный перебор)."""
        for path in paths:
            try:
                js = self.get_json(path, params, retries=2)
            except Exception as e:  # noqa: BLE001 — перебор кандидатов по определению шумный
                log.info("endpoint %s: недоступен (%s)", path, e)
                continue
            blocks = {k: v for k, v in js.items()
                      if isinstance(v, dict) and "columns" in v and v.get("data")}
            if blocks:
                log.info("endpoint %s: работает (блоки: %s)", path, ", ".join(blocks))
                return path, js
            log.info("endpoint %s: пустой ответ (нет блоков с данными)", path)
        return None, {}


# ---------------------------------------------------------------- парсеры кодов инструментов
def _is_leap(y: int) -> bool:
    return y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)


def _month_last_day(y: int, m: int) -> int:
    return [31, 29 if _is_leap(y) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]


def _nth_weekday(y: int, m: int, weekday: int, n: int) -> date:
    """n-й (1-based) день недели weekday (пн=0) месяца; n=5 при отсутствии — последний такой день."""
    first = date(y, m, 1)
    d = first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))
    if d.month != m:
        d -= timedelta(days=7)
    return d


def _resolve_year(digit: int, ref: date, month: int) -> int:
    """Год по последней цифре года: ближайший год с этой цифрой, чья номинальная дата
    (середина месяца) не раньше чем ref-40д (недельные серии кодируются по месяцу четверга/среды,
    поэтому реальная экспирация может быть на несколько дней раньше номинального месяца)."""
    for y in range(ref.year - 2, ref.year + 4):
        if y % 10 == digit and date(y, month, 15) >= ref - timedelta(days=40):
            return y
    return ref.year


def _approx_expiry(year: int, month: int, settle_letter: str | None,
                   weekly_letter: str | None) -> str:
    """Номинальная экспирация по коду (ПРИБЛИЖЕНИЕ, справочник перекрывает):
    фьючерсные опционы — четверг (еженедельные — W-й четверг месяца по букве недели,
    остальные — третий четверг); премиальные на спот — среда аналогично."""
    weekday = 2 if settle_letter == "C" else 3        # среда=2, четверг=3
    if weekly_letter:
        n = ord(weekly_letter) - ord("A") + 1
        return _nth_weekday(year, month, weekday, n).isoformat()
    return _nth_weekday(year, month, weekday, 3).isoformat()


def parse_future_code(code: str, trade_date: str | date | None = None) -> tuple[str | None, str | None]:
    """Код фьючерса FORTS ('RIH6', 'SiZ4', 'GMKR6') -> (актив-префикс, экспирация ~конец месяца).

    Коды без буквы месяца (GMKR6 — вечные/иные циклы) дают экспирацию None; суффикс _YYYY
    (переименование после переиспользования кода, напр. SiH6_2016) отбрасывается.
    Приближение годится только для связки опцион-серия; точнее — LASTTRADEDATE справочника.
    """
    raw = str(code).strip().split("_")[0]
    ref = trade_date if isinstance(trade_date, date) else (
        date.fromisoformat(str(trade_date)) if trade_date else date.today())
    m = FUT_RE.match(raw)
    if m:
        asset, month_l, y = m.group(1), m.group(2), int(m.group(3))
        month = FUT_MONTH_LETTERS[month_l]
        year = _resolve_year(y, ref, month)
        return asset, f"{year:04d}-{month:02d}-{_month_last_day(year, month):02d}"
    m = FUT_RE_NO_MONTH.match(raw)
    if m:
        return m.group(1), None
    return None, None


def parse_option_code(code: str, trade_date: str | date | None = None) -> dict[str, Any]:
    """Код опциона -> underlying/callput/strike/expiration (где парсится) + подсказки типа.

    Приоритет форматов (реальный рынок — первым):
    1) «длинный» код SHORTNAME {БА}{P|M}{DDMMYY}{C|P}{E|A}{страйк} — точная экспирация;
    2) краткий код FORTS {префикс}{страйк}[K]{месяц A-X}{год}{недельная} — основной SECID;
    3) устаревший с пробелом {код фьючерса} {страйк}[K]{месяц};
    4) легаси {контракт}.{CALL|PUT}; 5) неподтверждённый кандидат каркаса (см. OPT_UNVERIFIED_RE).
    Справочник ISS (STRIKE/OPTIONTYPE/LASTTRADEDATE) всегда перекрывает результат парсера.
    """
    empty = {"underlying_asset": None, "callput": None, "strike": None, "expiration_date": None,
             "expiration_is_approx": True, "is_weekly": False, "weekly_letter": None,
             "settlement_letter": None, "contract_kind_hint": None, "exercise_style_hint": None,
             "code_format": "unknown"}
    raw = str(code).strip()
    if not raw:
        return empty
    ref = trade_date if isinstance(trade_date, date) else (
        date.fromisoformat(str(trade_date)) if trade_date else date.today())

    m = OPT_FULL_RE.match(raw)
    if m:
        asset, kind_l, dd, mm, yy, cp, ex, strike = m.groups()
        kind, style = ("premium", "european") if kind_l == "P" else ("margined_futures",
                                                                      "american" if ex == "A" else "european")
        return {"underlying_asset": asset, "callput": "CALL" if cp == "C" else "PUT",
                "strike": float(strike.replace(",", ".")),
                "expiration_date": f"20{yy}-{mm}-{dd}", "expiration_is_approx": False,
                "is_weekly": False, "weekly_letter": None, "settlement_letter": None,
                "contract_kind_hint": kind, "exercise_style_hint": style, "code_format": "full"}

    m = OPT_FORTS_RE.match(raw)
    if m:
        prefix, strike_s, settle_l, month_l, ydig, week_l, _suffix = m.groups()
        month = OPT_MONTH_LETTERS[month_l]
        is_call = month_l <= "L"
        year = _resolve_year(int(ydig), ref, month)
        kind, style = OPT_SETTLE_LETTER.get(settle_l, (None, None)) if settle_l else (None, None)
        return {"underlying_asset": prefix, "callput": "CALL" if is_call else "PUT",
                "strike": float(strike_s.replace(",", ".")),
                "expiration_date": _approx_expiry(year, month, settle_l, week_l),
                "expiration_is_approx": True, "is_weekly": week_l is not None,
                "weekly_letter": week_l, "settlement_letter": settle_l,
                "contract_kind_hint": kind, "exercise_style_hint": style, "code_format": "forts_short"}

    m = OPT_SPACED_RE.match(raw)
    if m:
        base, strike_s, settle_l, month_l = m.groups()
        asset, _fut_exp = parse_future_code(base, ref)
        month = OPT_MONTH_LETTERS[month_l]
        # год — из кода базового фьючерса, если там есть цифра года; иначе по месяцу и trade_date
        ydig = re.search(r"(\d)$", base)
        year = _resolve_year(int(ydig.group(1)), ref, month) if ydig else _resolve_year(0, ref, month)
        kind, style = OPT_SETTLE_LETTER.get(settle_l, (None, None)) if settle_l else (None, None)
        return {"underlying_asset": asset or re.match(r"^[A-Za-z]+", base).group(0),
                "callput": "CALL" if month_l <= "L" else "PUT",
                "strike": float(strike_s.replace(",", ".")),
                "expiration_date": _approx_expiry(year, month, settle_l, None),
                "expiration_is_approx": True, "is_weekly": False, "weekly_letter": None,
                "settlement_letter": settle_l, "contract_kind_hint": kind,
                "exercise_style_hint": style, "code_format": "spaced"}

    m = OPT_LEGACY_RE.match(raw)
    if m:
        base, kind_s = m.groups()
        return {**empty, "underlying_asset": re.match(r"^[A-Za-z]+", base).group(0)
                if re.match(r"^[A-Za-z]+", base) else None,
                "callput": kind_s, "strike": _strike_from_tail(base), "code_format": "legacy"}

    m = OPT_UNVERIFIED_RE.match(raw)
    if m:
        asset, ymd, cp, strike = m.group(1), m.group(2), m.group(3), m.group(4)
        return {**empty, "underlying_asset": asset, "callput": "CALL" if cp == "C" else "PUT",
                "strike": float(strike.replace(",", ".")),
                "expiration_date": f"20{ymd[:2]}-{ymd[2:4]}-{ymd[4:6]}",
                "expiration_is_approx": False, "code_format": "unverified_legacy"}

    return empty


def _strike_from_tail(base: str) -> float | None:
    digits = re.findall(r"\d+$", base)
    return float(digits[-1]) if digits else None


def normalize_series_type(v: Any) -> str | None:
    """Серия из справочника: Q/M/W и текстовые варианты -> weekly/monthly/quarterly."""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    s = str(v).strip().upper()
    return {"Q": "quarterly", "QUARTERLY": "quarterly", "КВАРТАЛЬНАЯ": "quarterly",
            "M": "monthly", "MONTHLY": "monthly", "МЕСЯЧНАЯ": "monthly",
            "W": "weekly", "WEEKLY": "weekly", "НЕДЕЛЬНАЯ": "weekly"}.get(s)


def series_type_of(expiration: str | None, trade_date: str, weekly_letter: str | None = None,
                   directory_type: str | None = None) -> str:
    """Тип серии: справочник > недельная буква кода > эвристика (квартальные = мар/июн/сен/дек,
    до экспирации <=7 дней без недельной буквы = weekly)."""
    dt = normalize_series_type(directory_type)
    if dt:
        return dt
    if weekly_letter:
        return "weekly"
    try:
        d = date.fromisoformat(str(expiration))
        td = date.fromisoformat(str(trade_date))
    except (ValueError, TypeError):
        return "unknown"
    if (d - td).days <= 7:
        return "weekly"
    return "quarterly" if d.month in (3, 6, 9, 12) else "monthly"


def contract_policy_of(asset: str | None, config: dict) -> tuple[str, str]:
    policy = (config.get("contract_policy") or {}) if config else {}
    if asset and asset in policy:
        p = policy[asset]
        return (p.get("contract_kind", DEFAULT_POLICY[0]), p.get("exercise_style", DEFAULT_POLICY[1]))
    return DEFAULT_POLICY


def era_of(d: str, config: dict) -> str:
    """Разметка эпох для стратификации сплитов (data_quality.epochs)."""
    year = int(str(d)[:4])
    if year <= 2013:
        return "pre2014"
    if year == 2022:
        return "2022_stress"
    if year in (2024, 2025):
        return "2024_2025"
    if year >= 2023:
        return "2023plus_premium_options" if year == 2023 else str(year)
    return str(year)


# ---------------------------------------------------------------- конверсия блоков ISS -> DataFrame
def block_to_df(iss_json: dict, prefer: list[str] | None = None) -> pd.DataFrame:
    """Первый непустой блок (или из prefer) -> DataFrame с колонками ISS."""
    if prefer:
        for name in prefer:
            if name in iss_json and iss_json[name].get("data"):
                return _df(iss_json[name])
    for name, block in iss_json.items():
        if isinstance(block, dict) and "columns" in block and block.get("data"):
            return _df(block)
    return pd.DataFrame()


def merged_blocks(iss_json: dict, names: list[str]) -> pd.DataFrame:
    """Склеивает блоки securities+marketdata по SECID (live-доска отдаёт их двумя блоками)."""
    frames = []
    base = None
    for name in names:
        if name in iss_json and iss_json[name].get("data"):
            df = _df(iss_json[name])
            if base is None:
                base = df
            elif "SECID" in df.columns and "SECID" in base.columns:
                extra = [c for c in df.columns if c != "SECID" and c not in base.columns]
                base = base.merge(df[["SECID"] + extra], on="SECID", how="left")
            frames.append(df)
    return base if base is not None else pd.DataFrame()


def _df(block: dict) -> pd.DataFrame:
    return pd.DataFrame(block["data"], columns=block["columns"])


def pick(df: pd.DataFrame, *candidates: str) -> str | None:
    """Имя колонки из списка кандидатов, реально присутствующей в выдаче ISS."""
    for c in candidates:
        if c in df.columns:
            return c
    return None


def to_num(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce")


def col_num(df: pd.DataFrame, *candidates: str) -> pd.Series:
    """Числовая серия по первому найденному кандидату колонки ISS; нет колонки — NaN."""
    col = pick(df, *candidates)
    if col is None:
        return pd.Series(float("nan"), index=df.index, dtype="float64")
    return to_num(df[col])


def no_zero(series: pd.Series) -> pd.Series:
    """ISS пишет 0 вместо отсутствующей цены (live-доска): 0 -> NaN, не ноль."""
    s = to_num(series)
    return s.mask(s <= 0)


# ---------------------------------------------------------------- справочники
def load_board_directory(client: ISSClient, path: str) -> pd.DataFrame:
    """Текущий справочник инструментов (блок securities) рынка; пустой df при недоступности."""
    try:
        js = client.get_json(path, {"iss.only": "securities", "iss.meta": "off"})
    except Exception as e:  # noqa: BLE001
        log.warning("справочник %s недоступен: %s", path, e)
        return pd.DataFrame()
    return block_to_df(js, prefer=["securities"])


def load_series_directory(client: ISSClient, asset_codes: list[str]) -> pd.DataFrame:
    """Справочник опционных серий по активам (calendar_reference.securities_directory/expirations).

    Запросы: без фильтра — все серии актива; с series_type=Q — только квартальные
    (подтверждено рабочим кодом; отдельной колонки типа может не быть, поэтому квартальные
    помечаем по принадлежности к Q-выборке). Колонки ответа: name, expiration_date,
    option_on_spot (0=на фьючерс/маржируемый, 1=на спот/премиальный), is_traded,
    central_strike, underlying_asset (+ опционально series_type).
    """
    frames = []
    for asset in sorted({a for a in asset_codes if a}):
        rows_all, quarterly_names = pd.DataFrame(), set()
        try:
            js = client.get_json(SERIES_PATH, {"asset_code": asset, "iss.meta": "off"})
            rows_all = block_to_df(js, prefer=["series"])
        except Exception as e:  # noqa: BLE001
            log.warning("серии %s: %s", asset, e)
        try:
            jsq = client.get_json(SERIES_PATH, {"asset_code": asset, "series_type": "Q", "iss.meta": "off"})
            qdf = block_to_df(jsq, prefer=["series"])
            if not qdf.empty and "name" in qdf.columns:
                quarterly_names = set(qdf["name"].astype(str))
        except Exception as e:  # noqa: BLE001
            log.info("серии %s: Q-выборка недоступна (%s), квартальные — по эвристике", asset, e)
        if rows_all.empty:
            continue
        rows_all = rows_all.copy()
        rows_all["_asset_code_query"] = asset
        rows_all["_is_quarterly_series"] = rows_all.get("name", "").astype(str).isin(quarterly_names) \
            if "name" in rows_all.columns else False
        frames.append(rows_all)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def _series_lookup(series_dir: pd.DataFrame) -> dict[tuple[str, str], dict]:
    """(канонический актив, дата экспирации) -> {series_type_hint, option_on_spot, name}."""
    out: dict[tuple[str, str], dict] = {}
    if series_dir is None or series_dir.empty:
        return out
    for row in series_dir.itertuples(index=False):
        d = row._asdict()
        asset = canonical_asset(d.get("_asset_code_query")) or canonical_asset(d.get("underlying_asset"))
        exp = str(d.get("expiration_date") or "")[:10]
        if not asset or not exp:
            continue
        stype = normalize_series_type(d.get("series_type")) if "series_type" in d else None
        if stype is None and d.get("_is_quarterly_series") is True:
            stype = "quarterly"
        key = (asset, exp)
        # при конфликте preference — строке с явным series_type
        if key not in out or (out[key].get("series_type_hint") is None and stype):
            out[key] = {"series_type_hint": stype, "option_on_spot": d.get("option_on_spot"),
                        "name": d.get("name")}
    return out


# ---------------------------------------------------------------- обогащение справочником
def _enrich_options(out: pd.DataFrame, directory: pd.DataFrame, series_dir: pd.DataFrame,
                    trade_date_str: str, config: dict) -> pd.DataFrame:
    """Парсер кодов + перекрытия из справочников ISS (приоритет — справочник).

    Реальные колонки справочника опционов (блок securities, см. README):
    SECID, SHORTNAME, OPTIONTYPE (C/P), STRIKE, LASTTRADEDATE (экспирация), LASTDELDATE,
    ASSETCODE, UNDERLYINGASSET (код фьючерса у маржируемых / спот у премиальных),
    SETTLEPRICE_CLR, PREVSETTLEPRICE, UNDERLYINGSETTLEPRICE, CENTRALSTRIKE, MINSTEP, STEPPRICE.
    """
    if out.empty:
        return out
    parsed = out["secid"].map(lambda s: parse_option_code(str(s), trade_date_str)).apply(pd.Series)
    for c in ["underlying_asset", "callput", "strike", "expiration_date", "expiration_is_approx",
              "is_weekly", "weekly_letter", "settlement_letter", "contract_kind_hint",
              "exercise_style_hint", "code_format"]:
        if c not in parsed.columns:
            parsed[c] = None
    out["_parsed_asset"] = parsed["underlying_asset"]
    out["_weekly_letter"] = parsed["weekly_letter"]
    out["_kind_hint"] = parsed["contract_kind_hint"]
    out["_style_hint"] = parsed["exercise_style_hint"]
    out["_settle_letter"] = parsed["settlement_letter"]

    # короткий код может не распарситься (новые форматы) — пробуем длинный SHORTNAME
    need = out["_parsed_asset"].isna() & out.get("shortname", "").astype(str).str.strip().ne("")
    if need.any() and "shortname" in out.columns:
        alt = out.loc[need, "shortname"].map(lambda s: parse_option_code(str(s), trade_date_str)).apply(pd.Series)
        for c in ["underlying_asset", "callput", "strike", "expiration_date", "contract_kind_hint",
                  "exercise_style_hint"]:
            if c in alt.columns:
                out.loc[need, {"underlying_asset": "_parsed_asset", "callput": "callput",
                               "strike": "strike", "expiration_date": "expiration_date",
                               "contract_kind_hint": "_kind_hint", "exercise_style_hint": "_style_hint"}[c]] = alt[c].values
        out.loc[need, "expiration_is_approx"] = alt.get("expiration_is_approx", True).values \
            if "expiration_is_approx" in alt.columns else True

    out["strike"] = to_num(out["strike"]) if "strike" in out else float("nan")
    out["strike"] = out["strike"].fillna(to_num(parsed["strike"]))
    out["callput"] = out["callput"].fillna(parsed["callput"]) if "callput" in out else parsed["callput"]
    # нормализация CALLPUT/OPTIONTYPE (C/P, Call/Put) к CALL/PUT
    cp = out["callput"].astype(str).str.upper().str.strip()
    out["callput"] = cp.map(lambda v: {"C": "CALL", "P": "PUT", "CALL": "CALL", "PUT": "PUT"}.get(v)).fillna(out["callput"])
    out["expiration_date"] = out["expiration_date"].fillna(parsed["expiration_date"]) \
        if "expiration_date" in out else parsed["expiration_date"]
    out["expiration_is_approx"] = out["expiration_is_approx"].fillna(parsed["expiration_is_approx"]) \
        if "expiration_is_approx" in out else parsed["expiration_is_approx"]

    dirinfo = pd.DataFrame()
    if directory is not None and not directory.empty and "SECID" in directory.columns:
        dirinfo = directory.drop_duplicates("SECID").set_index("SECID").reindex(out["secid"])
        out = out.copy()
        # OPTIONTYPE перекрывает парсер
        if "OPTIONTYPE" in dirinfo.columns:
            ot = dirinfo["OPTIONTYPE"].astype(str).str.upper().str.strip()
            mapped = ot.map(lambda v: {"C": "CALL", "P": "PUT", "CALL": "CALL", "PUT": "PUT"}.get(v))
            out["callput"] = mapped.where(mapped.notna(), out["callput"])
        if "CALLPUT" in dirinfo.columns:      # на случай старых схем выдачи
            mapped = dirinfo["CALLPUT"].astype(str).str.upper()
            mapped = mapped.map(lambda v: {"C": "CALL", "P": "PUT", "CALL": "CALL", "PUT": "PUT"}.get(v))
            out["callput"] = mapped.where(mapped.notna(), out["callput"])
        if "STRIKE" in dirinfo.columns:
            out["strike"] = to_num(dirinfo["STRIKE"]).where(to_num(dirinfo["STRIKE"]).notna(), out["strike"])
        for src, dst in [("LASTTRADEDATE", "expiration_date"), ("LASTDELDATE", "expiration_date")]:
            if src in dirinfo.columns:
                vals = dirinfo[src].astype(str).str[:10]
                vals = vals.where(vals.str.match(r"\d{4}-\d{2}-\d{2}"))
                m = vals.notna()
                out.loc[m, dst] = vals[m]
                out.loc[m, "expiration_is_approx"] = False
        if "UNDERLYINGSETTLEPRICE" in dirinfo.columns:
            out["underlying_settle_price"] = to_num(dirinfo["UNDERLYINGSETTLEPRICE"])
        if "ASSETCODE" in dirinfo.columns:
            out["_assetcode_dir"] = dirinfo["ASSETCODE"]
        if "UNDERLYINGASSET" in dirinfo.columns:
            out["_underlying_dir"] = dirinfo["UNDERLYINGASSET"]

    # канонический актив: парсер (префикс SECID) прежде всего, иначе ASSETCODE справочника
    dir_asset = out["_assetcode_dir"].map(canonical_asset) if "_assetcode_dir" in out.columns else pd.Series(None, index=out.index)
    out["underlying_asset"] = out["_parsed_asset"].fillna(dir_asset)
    out["underlying_asset"] = out["underlying_asset"].map(canonical_asset)

    # справочник серий: option_on_spot решает семейство (0 — фьючерс, 1 — спот/премиальный)
    sidx = _series_lookup(series_dir)
    kind, style, stype_hint, spot_flag = [], [], [], []
    for _, r in out.iterrows():
        key = (r.get("underlying_asset"), str(r.get("expiration_date") or "")[:10])
        srow = sidx.get(key)
        k = s = None
        if srow is not None:
            if srow.get("option_on_spot") is not None and not (isinstance(srow.get("option_on_spot"), float) and pd.isna(srow.get("option_on_spot"))):
                try:
                    on_spot = int(float(srow["option_on_spot"]))
                except (TypeError, ValueError):
                    on_spot = None
                spot_flag.append(on_spot)
                if on_spot == 1:
                    k, s = "premium", "european"
                elif on_spot == 0:
                    k, s = "margined_futures", "american"
            stype_hint.append(srow.get("series_type_hint"))
        else:
            spot_flag.append(None)
            stype_hint.append(None)
        if k is None:
            k, s = r.get("_kind_hint"), r.get("_style_hint")
        if not k:
            k, s = contract_policy_of(r.get("underlying_asset"), config)
        kind.append(k)
        style.append(s)
    # окончательный приоритет семейства: справочник серий > буква K/полный код > политика по активу
    # (строкой выше _kind_hint мог перезаписать серийное значение только при его отсутствии)
    out["contract_kind"], out["exercise_style"] = kind, style
    out["_option_on_spot"] = spot_flag
    out["_series_type_hint"] = stype_hint

    out["series_type"] = [
        series_type_of(r.get("expiration_date"), trade_date_str, r.get("_weekly_letter"),
                       r.get("_series_type_hint")) for _, r in out.iterrows()]

    # underlying_future из справочника — только для маржируемых (у премиальных там спот-актив)
    if "_underlying_dir" in out.columns:
        m = (out["contract_kind"] == "margined_futures") & out["_underlying_dir"].notna()
        out.loc[m, "underlying_future"] = out.loc[m, "_underlying_dir"]

    out["era"] = out["trade_date"].map(lambda t: era_of(str(t), config)) if "trade_date" in out else era_of(trade_date_str, config)
    drop = [c for c in out.columns if c.startswith("_")]
    return out.drop(columns=drop)


def _finalize_options(df: pd.DataFrame) -> pd.DataFrame:
    df = df.reindex(columns=OPTIONS_SCHEMA)
    for c in NUMERIC_OPTIONS + ["num_trades", "volume_today", "open_positions", "dte"]:
        if c in df.columns:
            df[c] = to_num(df[c])
    if "is_liquid" not in df or df["is_liquid"].isna().all():
        df["is_liquid"] = df["is_liquid"].fillna(False) if "is_liquid" in df else False
    return df


def _finalize_futures(df: pd.DataFrame) -> pd.DataFrame:
    df = df.reindex(columns=FUTURES_SCHEMA)
    for c in NUMERIC_FUTURES + ["volume_today", "num_trades", "open_positions", "dte"]:
        if c in df.columns:
            df[c] = to_num(df[c])
    return df


def apply_liquidity_filters(df: pd.DataFrame, config: dict) -> pd.DataFrame:
    """data_quality.filters.liquidity: помечает is_liquid/is_near_expiry/dte, строки не удаляет."""
    if df is None or df.empty:
        return df
    liq = {**LIQUIDITY_DEFAULTS, **(config.get("liquidity") or {})} if config else LIQUIDITY_DEFAULTS
    ok = pd.Series(True, index=df.index)
    if "num_trades" in df.columns:
        ok &= df["num_trades"].fillna(0) >= liq["min_num_trades"]
    if "volume_today" in df.columns:
        ok &= df["volume_today"].fillna(0) >= liq["min_volume"]
    if "open_positions" in df.columns:
        ok &= df["open_positions"].fillna(0) >= liq["min_open_interest"]
    price_ok = pd.Series(False, index=df.index)
    for c in ("settle_price", "best_bid", "best_ask"):
        if c in df.columns:
            price_ok |= df[c].notna()
    ok &= price_ok
    if "best_bid" in df.columns and "best_ask" in df.columns and df["best_bid"].notna().any():
        mid = (df["best_bid"] + df["best_ask"]) / 2
        spread = (df["best_ask"] - df["best_bid"]) / mid.replace(0, float("nan"))
        ok &= (spread <= liq["max_spread_frac"]) | spread.isna()
    if "delta" in df.columns and df["delta"].notna().any():
        ok &= df["delta"].abs().between(liq["delta_min"], liq["delta_max"]) | df["delta"].isna()
    near = TENOR_DEFAULTS["near_drop_days"]
    ten = (config.get("tenor_window") or {}) if config else {}
    near = ten.get("near_expiration_drop_days", near)
    if "expiration_date" in df.columns and "trade_date" in df.columns:
        dte = (pd.to_datetime(df["expiration_date"], errors="coerce")
               - pd.to_datetime(df["trade_date"], errors="coerce")).dt.days
        df["dte"] = dte
        df["is_near_expiry"] = dte.fillna(9999) <= near
    df["is_liquid"] = ok
    return df


def map_option_to_future(options: pd.DataFrame, futures: pd.DataFrame) -> pd.DataFrame:
    """option_to_future_map: фьючерс той же серии (канонический актив + месяц экспирации,
    иначе ближайший с экспирацией >= опциона). Уже заполненный справочником не трогаем."""
    options = options.copy()
    if "underlying_future" not in options.columns:
        options["underlying_future"] = None
    if options.empty or futures is None or futures.empty:
        return options
    fut = futures.copy()
    fut["_exp_dt"] = pd.to_datetime(fut["expiration_date"], errors="coerce")
    fut = fut.dropna(subset=["_exp_dt", "underlying_asset"])
    groups = {a: g.sort_values("_exp_dt") for a, g in fut.groupby(fut["underlying_asset"].map(canonical_asset))}

    def find(row) -> str | None:
        if isinstance(row.get("underlying_future"), str) and row.get("underlying_future"):
            return row.get("underlying_future")
        g = groups.get(canonical_asset(row.get("underlying_asset")))
        if g is None or g.empty:
            return None
        exp = pd.to_datetime(row.get("expiration_date"), errors="coerce")
        if pd.isna(exp):
            return g["secid"].iloc[0]
        same_month = g[(g["_exp_dt"].dt.year == exp.year) & (g["_exp_dt"].dt.month == exp.month)]
        if not same_month.empty:
            return same_month["secid"].iloc[0]
        nxt = g[g["_exp_dt"] >= exp]
        return nxt["secid"].iloc[0] if not nxt.empty else None

    options["underlying_future"] = options.apply(find, axis=1)
    return options


# ---------------------------------------------------------------- сбор таблиц: история (EOD)
def collect_options_history(client: ISSClient, d: str, directory: pd.DataFrame,
                            series_dir: pd.DataFrame, config: dict,
                            assetcode: str | None = None) -> pd.DataFrame:
    """EOD-срез опционов: history/.../options/securities?date= (постранично, весь рынок дня).

    Реальные колонки истории (README): TRADEDATE, SECID, BOARDID, OPEN, LOW, HIGH, CLOSE,
    VALUE, VOLUME, OPENPOSITION, OPENPOSITIONVALUE, SETTLEPRICE, WAPRICE, SETTLEPRICEDAY,
    CHANGE, QTY, NUMTRADES (+ THEOR_PRICE в последние дни на части выдач).
    """
    params = {"date": d}
    if assetcode:
        params["assetcode"] = assetcode
    js = client.get_paginated(OPTIONS_HISTORY_PATH, params, prefer=["history"])
    if not js:
        log.info("%s: опционная история пуста (выходной/праздник?)", d)
        return pd.DataFrame(columns=OPTIONS_SCHEMA)
    df = block_to_df(js, prefer=["history"])
    if df.empty:
        return pd.DataFrame(columns=OPTIONS_SCHEMA)

    out = pd.DataFrame({"trade_date": d, "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    out["settle_price"] = col_num(df, "SETTLEPRICE", "SETTLEMENTPRICE", "SETTLEMENT")
    out["volume_today"] = col_num(df, "VOLUME", "VOLTODAY")
    out["num_trades"] = col_num(df, "NUMTRADES", "TRADES")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS", "OPENINTEREST")
    out["last_price"] = no_zero(col_num(df, "CLOSE", "LASTPRICE", "LAST"))
    out["theor_price"] = col_num(df, "THEOR_PRICE", "THEORPRICE", "THEORYPRICE")
    for c in ["best_bid", "best_ask", "last_trade_time", "iv_exchange",
              "delta", "gamma", "vega", "theta", "underlying_settle_price"]:
        out[c] = float("nan")   # в истории ISS этих полей нет; их даёт live-срез
    out["snapshot_time"] = f"{d} 18:30:00"
    out["snapshot_basis"] = "eod_history_evening_clearing_settle"
    out["snapshot_phase"] = "evening_clearing"
    out["iv_mismatch_flag"] = False
    out = _enrich_options(out, directory, series_dir, d, config)
    # приостановка: нет расчётной цены — ряд не торговался и не пересчитывался
    out["is_halted"] = out["settle_price"].isna()
    return _finalize_options(out)


def collect_futures_history(client: ISSClient, d: str, directory: pd.DataFrame,
                            config: dict, assetcode: str | None = None) -> pd.DataFrame:
    """EOD-срез фьючерсов: history/.../forts/securities?date= (тот же торговый день, что и опционы).

    Колонки истории фьючерсов: TRADEDATE, SECID, BOARDID, OPEN, HIGH, LOW, CLOSE,
    SETTLEPRICE, VOLUME, OPENPOSITION, NUMTRADES, VALUE (см. README).
    """
    params = {"date": d}
    if assetcode:
        params["assetcode"] = assetcode
    js = client.get_paginated(FUTURES_HISTORY_PATH, params, prefer=["history"])
    if not js:
        return pd.DataFrame(columns=FUTURES_SCHEMA)
    df = block_to_df(js, prefer=["history"])
    if df.empty:
        return pd.DataFrame(columns=FUTURES_SCHEMA)

    out = pd.DataFrame({"trade_date": d, "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    out["settle_price"] = col_num(df, "SETTLEPRICE", "SETTLEMENTPRICE")
    out["open"] = no_zero(col_num(df, "OPEN"))
    out["high"] = no_zero(col_num(df, "HIGH"))
    out["low"] = no_zero(col_num(df, "LOW"))
    out["close"] = no_zero(col_num(df, "CLOSE"))
    out["last_price"] = out["close"]
    out["volume_today"] = col_num(df, "VOLUME", "VOLTODAY")
    out["num_trades"] = col_num(df, "NUMTRADES")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS", "OPENINTEREST")
    for c in ["best_bid", "best_ask"]:
        out[c] = float("nan")   # в истории нет; live-срез дополнит

    parsed = out["secid"].map(lambda s: parse_future_code(str(s), d)).apply(pd.Series)
    out["underlying_asset"] = parsed[0]
    out["expiration_date"] = parsed[1]
    out["expiration_is_approx"] = parsed[1].notna()
    if directory is not None and not directory.empty and "SECID" in directory.columns:
        dirinfo = directory.drop_duplicates("SECID").set_index("SECID").reindex(out["secid"])
        if "LASTTRADEDATE" in dirinfo.columns:
            vals = dirinfo["LASTTRADEDATE"].astype(str).str[:10]
            m = vals.notna() & vals.str.match(r"\d{4}-\d{2}-\d{2}")
            out.loc[m, "expiration_date"] = vals[m]
            out.loc[m, "expiration_is_approx"] = False
        if "ASSETCODE" in dirinfo.columns:
            dasset = dirinfo["ASSETCODE"].map(canonical_asset)
            out["underlying_asset"] = out["underlying_asset"].fillna(dasset)
    out["underlying_asset"] = out["underlying_asset"].map(canonical_asset)
    out["snapshot_time"] = f"{d} 18:30:00"
    out["snapshot_basis"] = "eod_history_evening_clearing_settle"
    out["snapshot_phase"] = "evening_clearing"
    out["era"] = out["trade_date"].map(lambda t: era_of(str(t), config))
    return _finalize_futures(out)


def collect_spot_history(client: ISSClient, d: str, config: dict) -> pd.DataFrame:
    """underlying_spot: OHLC базовых активов (пути из YAML spot_sources или SPOT_SOURCES)."""
    sources = (config.get("spot_sources") or SPOT_SOURCES) if config else SPOT_SOURCES
    frames = []
    for src in sources:
        try:
            js = client.get_paginated(src["path"], {"date": d}, prefer=["history"])
        except Exception as e:  # noqa: BLE001
            log.warning("spot %s: %s", src["ticker"], e)
            continue
        df = block_to_df(js, prefer=["history"])
        if df.empty:
            continue
        out = pd.DataFrame({"trade_date": d, "ticker": src["ticker"]})
        for name, cands in [("open", ["OPEN"]), ("high", ["HIGH"]), ("low", ["LOW"]),
                            ("close", ["CLOSE"]), ("volume", ["VOLUME", "VALTODAY"]),
                            ("num_trades", ["NUMTRADES"])]:
            out[name] = col_num(df, *cands) if name != "close" else no_zero(col_num(df, *cands))
        frames.append(out)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def collect_rvi(client: ISSClient, d: str, rvi_csv: str | None = None) -> pd.DataFrame:
    """rvi_value на дату: история индекса RVI (CLOSE); fallback — CSV (date,rvi_value)."""
    if rvi_csv:
        rf = pd.read_csv(rvi_csv)
        col_d = pick(rf, "date", "TRADEDATE")
        col_v = pick(rf, "rvi_value", "RVI", "value", "CLOSE")
        if col_d and col_v:
            row = rf[rf[col_d].astype(str).str[:10] == d]
            if len(row):
                return pd.DataFrame([{"trade_date": d, "rvi_value": float(row[col_v].iloc[0]),
                                      "source_path": f"csv:{rvi_csv}"}])
    path, js = client.try_paths(RVI_PATHS, {"from": d, "till": d}, prefer=["history"])
    if path is None:
        log.warning("RVI: ни один из эндпоинтов-кандидатов не ответил на %s; нужен --rvi-csv", d)
        return pd.DataFrame()
    df = block_to_df(js, prefer=["history"])
    val_col = pick(df, "CLOSE", "VALUE", "RVI", "LAST")
    out = pd.DataFrame({"trade_date": d,
                        "rvi_value": to_num(df[val_col]) if val_col else float("nan"),
                        "source_path": path})
    return out


def _load_rates_csv(rates_csv: str) -> pd.DataFrame:
    rf = pd.read_csv(rates_csv)
    col_d = pick(rf, "date", "TRADEDATE")
    if col_d is None:
        rf["date"] = pd.NaT
        col_d = "date"
    rf["trade_date"] = pd.to_datetime(rf[col_d], errors="coerce").dt.strftime("%Y-%m-%d")
    for src, dst in [("ruonia", "ruonia"), ("key_rate", "cb_key_rate"), ("cb_key_rate", "cb_key_rate")]:
        if src in rf.columns and dst not in rf.columns:
            rf[dst] = to_num(rf[src])
    return rf


def collect_rates(client: ISSClient, d: str, rates_csv: str | None,
                  cbr: Any = None) -> pd.DataFrame:
    """rates на дату: публичный SOAP Банка России (CBRClient, диапазон кэшируется сборщиком)
    + CSV-импорт как приоритетный источник/дозаполнение. См. README, раздел ставок."""
    ruonia = key_rate = None
    source = None
    if rates_csv and Path(rates_csv).exists():
        rf = _load_rates_csv(rates_csv)
        row = rf[rf["trade_date"] == d]
        if len(row):
            ruonia = row["ruonia"].iloc[0] if "ruonia" in row else None
            key_rate = row["cb_key_rate"].iloc[0] if "cb_key_rate" in row else None
            source = f"csv:{rates_csv}"
    if cbr is not None:
        day = cbr.get(d)
        if day:
            if ruonia is None or (isinstance(ruonia, float) and pd.isna(ruonia)):
                ruonia = day.get("ruonia")
                source = "cbr_soap" if source is None else source
            if key_rate is None or (isinstance(key_rate, float) and pd.isna(key_rate)):
                key_rate = day.get("cb_key_rate")
                source = "cbr_soap" if source is None else source
    if ruonia is None and key_rate is None:
        return pd.DataFrame()
    return pd.DataFrame([{"trade_date": d, "ruonia": ruonia, "cb_key_rate": key_rate,
                          "source": source or "csv"}])


# ---------------------------------------------------------------- live-режим
def _now_msk() -> datetime:
    return datetime.now(MSK)


def collect_options_live(client: ISSClient, config: dict, directory: pd.DataFrame,
                         series_dir: pd.DataFrame, assetcodes: list[str] | None = None) -> pd.DataFrame:
    """Текущий срез доски: BID/OFFER, LAST, VOLTODAY, OPENPOSITION + справочный блок.

    Путь [П]: engines/futures/markets/options/securities?iss.only=securities,marketdata
    (по одному активу — параметр assets=ASSETCODE, как в боевом рабочем коде).
    Коэффициент 15-минутной задержки бесплатных данных ISS учитывайте при интерпретации.
    """
    now = _now_msk()
    frames = []
    paths = [(None, OPTIONS_BOARD_PATH)]
    if assetcodes:
        paths = [(a, OPTIONS_BOARD_PATH) for a in assetcodes]
    for asset, path in paths:
        params = {"iss.only": "securities,marketdata", "iss.meta": "off"}
        if asset:
            params["assets"] = asset
        try:
            js = client.get_json(path, params)
        except Exception as e:  # noqa: BLE001
            log.warning("options live (%s): %s", asset or "вся доска", e)
            continue
        frames.append(merged_blocks(js, ["securities", "marketdata"]))
    df = pd.concat([f for f in frames if not f.empty], ignore_index=True) if frames else pd.DataFrame()
    if df.empty:
        log.warning("options live: пустая доска (вне сессии?)")
        return pd.DataFrame(columns=OPTIONS_SCHEMA)

    out = pd.DataFrame({"trade_date": now.date().isoformat(),
                        "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    out["best_bid"] = no_zero(col_num(df, "BID", "BESTBID"))
    out["best_ask"] = no_zero(col_num(df, "OFFER", "BESTASK", "ASK"))
    out["last_price"] = no_zero(col_num(df, "LAST", "LASTPRICE"))
    tcol = pick(df, "TIME", "LASTTRADETIME", "UPDATETIME")
    out["last_trade_time"] = df[tcol] if tcol else float("nan")
    out["settle_price"] = col_num(df, "SETTLEPRICE_CLR", "SETTLEPRICE")   # расчётная последнего клиринга
    out["theor_price"] = col_num(df, "THEOR_PRICE", "THEORPRICE", "THEORYPRICE")
    out["iv_exchange"] = col_num(df, "VOLATILITY", "VOLA", "IV")
    for c, cands in [("delta", ["DELTA"]), ("gamma", ["GAMMA"]), ("vega", ["VEGA"]), ("theta", ["THETA"])]:
        out[c] = col_num(df, *cands)     # в публичной выдаче marketdata обычно отсутствуют -> NaN
    out["num_trades"] = col_num(df, "NUMTRADES")
    out["volume_today"] = col_num(df, "VOLTODAY", "VOLUME")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS")
    out["underlying_settle_price"] = col_num(df, "UNDERLYINGSETTLEPRICE")
    out["strike"] = col_num(df, "STRIKE")
    ecol = pick(df, "LASTTRADEDATE", "EXPIREDATE", "EXPIRATIONDATE")
    out["expiration_date"] = df[ecol].astype(str).str[:10] if ecol else float("nan")
    out["expiration_is_approx"] = out["expiration_date"].isna()
    out["callput"] = col_num(df, "OPTIONTYPE") if pick(df, "OPTIONTYPE") else ""
    if pick(df, "OPTIONTYPE"):
        out["callput"] = df[pick(df, "OPTIONTYPE")]
    out["underlying_asset"] = df[pick(df, "ASSETCODE")] if pick(df, "ASSETCODE") else float("nan")
    out["underlying_future"] = df[pick(df, "UNDERLYINGASSET")] if pick(df, "UNDERLYINGASSET") else float("nan")
    out["snapshot_time"] = now.strftime("%Y-%m-%d %H:%M:%S")
    out["snapshot_basis"] = "live_board_delayed15min"
    out["snapshot_phase"] = snapshot_phase(now)
    out["iv_mismatch_flag"] = False
    # справочник доски уже в ответе — используем его как directory (без лишнего запроса)
    dir_src = directory if directory is not None and not directory.empty else df
    out = _enrich_options(out, dir_src, series_dir, now.date().isoformat(), config)
    out["is_halted"] = out["best_bid"].isna() & out["best_ask"].isna()
    return _finalize_options(out)


def collect_futures_live(client: ISSClient, config: dict, assetcodes: list[str] | None = None) -> pd.DataFrame:
    """Текущие котировки фьючерсов (securities+marketdata): BID/OFFER/LAST — форвард для moneyness."""
    now = _now_msk()
    params = {"iss.only": "securities,marketdata", "iss.meta": "off"}
    try:
        js = client.get_json(FUTURES_BOARD_PATH, params)
    except Exception as e:  # noqa: BLE001
        log.warning("futures live: %s", e)
        return pd.DataFrame(columns=FUTURES_SCHEMA)
    df = merged_blocks(js, ["securities", "marketdata"])
    if df.empty:
        return pd.DataFrame(columns=FUTURES_SCHEMA)
    out = pd.DataFrame({"trade_date": now.date().isoformat(),
                        "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    out["best_bid"] = no_zero(col_num(df, "BID", "BESTBID"))
    out["best_ask"] = no_zero(col_num(df, "OFFER", "BESTASK", "ASK"))
    out["last_price"] = no_zero(col_num(df, "LAST", "LASTPRICE"))
    out["settle_price"] = col_num(df, "SETTLEPRICE_CLR", "SETTLEPRICE", "LASTSETTLEPRICE")
    for c in ["open", "high", "low"]:
        out[c] = no_zero(col_num(df, c.upper()))
    out["close"] = no_zero(col_num(df, "LAST"))
    out["volume_today"] = col_num(df, "VOLTODAY", "VOLUME")
    out["num_trades"] = col_num(df, "NUMTRADES")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS")
    parsed = out["secid"].map(lambda s: parse_future_code(str(s), out["trade_date"].iloc[0])).apply(pd.Series)
    ecol = pick(df, "LASTTRADEDATE", "LASTDELDATE", "EXPIREDATE")
    out["expiration_date"] = df[ecol].astype(str).str[:10] if ecol else parsed[1]
    out["expiration_is_approx"] = pd.Series(ecol is None, index=out.index)
    acol = pick(df, "ASSETCODE")
    out["underlying_asset"] = (df[acol].map(canonical_asset) if acol else parsed[0].map(canonical_asset))
    out["underlying_asset"] = out["underlying_asset"].fillna(parsed[0].map(canonical_asset))
    out["snapshot_time"] = now.strftime("%Y-%m-%d %H:%M:%S")
    out["snapshot_basis"] = "live_board_delayed15min"
    out["snapshot_phase"] = snapshot_phase(now)
    out["era"] = out["trade_date"].map(lambda t: era_of(str(t), config))
    return _finalize_futures(out)


# ---------------------------------------------------------------- сохранение
def save_partition(df: pd.DataFrame, out_dir: Path, table: str, d: str,
                   asset: str | None = None, force: bool = True) -> Path | None:
    """Партиция data/raw/{таблица}/date=YYYY-MM-DD/{asset}._all.{parquet|csv}.

    Атомарно: запись во временный файл в том же каталоге + os.replace —
    повторный запуск за тот же день перезаписывает партицию целиком, дублей нет.
    (force сохранён для совместимости CLI; перезапись теперь всегда атомарная.)
    """
    if df is None or df.empty:
        return None
    parts = [out_dir / table, f"date={d}"]
    if asset:
        parts.append(f"{asset}")
    ext = "parquet" if HAS_PA else "csv"
    target = out_dir.joinpath(*parts) / f"{'_' if asset else ''}{asset or 'all'}.{ext}"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.tmp{os.getpid()}")
    try:
        if HAS_PA:
            df.to_parquet(tmp, index=False)
        else:
            df.to_csv(tmp, index=False, encoding="utf-8")
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            tmp.unlink()
    return target


def group_and_save(df: pd.DataFrame, out_dir: Path, table: str, d: str,
                   asset_col: str | None = None, liquid_only: bool = False,
                   force: bool = True) -> int:
    """Сохраняет срез; при asset_col — по активам, плюс отдельный срез is_liquid."""
    n = 0
    if df is None or df.empty:
        return 0
    if liquid_only and "is_liquid" in df.columns:
        liq = df[df["is_liquid"].fillna(False)]
        if asset_col and not liq.empty:
            for asset, g in liq.groupby(asset_col):
                if save_partition(g, out_dir, f"{table}_liquid", d, str(asset), force) is not None:
                    n += 1
        elif save_partition(liq, out_dir, f"{table}_liquid", d, None, force) is not None:
            n += 1
    if asset_col:
        for asset, g in df.groupby(asset_col, dropna=False):
            if save_partition(g, out_dir, table, d, str(asset), force) is not None:
                n += 1
    elif save_partition(df, out_dir, table, d, None, force) is not None:
        n += 1
    return n


def log_coverage(table: str, d: str, df: pd.DataFrame) -> None:
    """Честное покрытие: строк всего / ликвидных, по активам."""
    if df is None or df.empty:
        log.info("%s %s: пусто", table, d)
        return
    msg = f"{table} {d}: {len(df)} строк"
    if "is_liquid" in df.columns:
        msg += f", ликвидных {int(df['is_liquid'].fillna(False).sum())}"
    log.info(msg)
    if "underlying_asset" in df.columns:
        for asset, g in df.groupby(df["underlying_asset"].fillna("(нет актива)")):
            liq = int(g["is_liquid"].fillna(False).sum()) if "is_liquid" in g.columns else len(g)
            log.info("  %s: %s — %d строк, ликвидных %d", table, asset, len(g), liq)


# ---------------------------------------------------------------- конфиг
def load_config(path: str | None) -> dict:
    if path and Path(path).exists() and yaml is not None:
        with open(path, encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    log.info("YAML-конфиг не найден — работаю со встроенными значениями по умолчанию")
    return {}


def _load_directories(client: ISSClient, config: dict) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Справочники один раз на прогон: опционы, фьючерсы, серии (текущая доска; для EOD-истории
    обогащение истёкших инструментов ограничено парсером кодов — см. README, раздел ограничений)."""
    opt_dir = load_board_directory(client, OPTIONS_BOARD_PATH)
    fut_dir = load_board_directory(client, FUTURES_BOARD_PATH)
    asset_codes = set()
    for df_ in (opt_dir, fut_dir):
        if not df_.empty and "ASSETCODE" in df_.columns:
            asset_codes |= {str(a) for a in df_["ASSETCODE"].dropna().unique()}
    series_dir = load_series_directory(client, sorted(asset_codes)) if asset_codes else pd.DataFrame()
    log.info("справочники: опционы=%d, фьючерсы=%d, серии=%d (активов: %d)",
             len(opt_dir), len(fut_dir), len(series_dir), len(asset_codes))
    return opt_dir, fut_dir, series_dir


# ---------------------------------------------------------------- прогоны
def _report_row(report: list[dict], d: str, table: str, df: pd.DataFrame | None, reason: str = "") -> None:
    n = 0 if df is None else len(df)
    liq = int(df["is_liquid"].fillna(False).sum()) if df is not None and not df.empty and "is_liquid" in df.columns else 0
    report.append({"trade_date": d, "table": table, "rows": n, "liquid_rows": liq,
                   "status": "ok" if n else "skipped", "reason": reason})


def run_eod(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    out_dir = Path(args.out)
    d0 = date.fromisoformat(args.from_date)
    d1 = date.fromisoformat(args.till_date)
    tables = args.tables
    opt_dir, fut_dir, series_dir = _load_directories(client, config)
    assetcodes = [a.strip() for a in (args.assets or "").split(",") if a.strip()] or [None]
    report: list[dict] = []
    d = d0
    while d <= d1:
        ds = d.isoformat()
        log.info("=== %s ===", ds)
        futures = pd.DataFrame(columns=FUTURES_SCHEMA)
        options = pd.DataFrame(columns=OPTIONS_SCHEMA)
        if "futures" in tables:
            frames = []
            for ac in assetcodes:
                try:
                    frames.append(collect_futures_history(client, ds, fut_dir, config, ac))
                except Exception as e:  # noqa: BLE001
                    log.warning("futures %s asset=%s: %s", ds, ac, e)
                    _report_row(report, ds, "futures_snapshot", None, f"asset={ac}: {e}")
            futures = pd.concat(frames, ignore_index=True) if frames else futures
            futures = apply_liquidity_filters(futures, config)
            futures = _finalize_futures(futures)
            group_and_save(futures, out_dir, "futures_snapshot", ds, "underlying_asset", True, args.force)
            log_coverage("futures_snapshot", ds, futures)
            _report_row(report, ds, "futures_snapshot", futures,
                        "" if not futures.empty else "история пуста (нет торгов/выходной)")
        if "options" in tables:
            frames = []
            for ac in assetcodes:
                try:
                    frames.append(collect_options_history(client, ds, opt_dir, series_dir, config, ac))
                except Exception as e:  # noqa: BLE001
                    log.warning("options %s asset=%s: %s", ds, ac, e)
                    _report_row(report, ds, "options_snapshot", None, f"asset={ac}: {e}")
            options = pd.concat(frames, ignore_index=True) if frames else options
            options = apply_liquidity_filters(options, config)
            options = map_option_to_future(options, futures)
            options = _finalize_options(options)
            group_and_save(options, out_dir, "options_snapshot", ds, "underlying_asset", True, args.force)
            log_coverage("options_snapshot", ds, options)
            _report_row(report, ds, "options_snapshot", options,
                        "" if not options.empty else "история пуста (нет торгов/выходной)")
            if options.empty and not futures.empty:
                log.warning("%s: фьючерсы есть, опционов нет — форвард для IV недоступен", ds)
        if "spot" in tables:
            spot = collect_spot_history(client, ds, config)
            save_partition(spot, out_dir, "underlying_spot", ds)
            _report_row(report, ds, "underlying_spot", spot, "" if not spot.empty else "все источники недоступны/пусты")
        if "rvi" in tables:
            rvi = collect_rvi(client, ds, getattr(args, "rvi_csv", None))
            save_partition(rvi, out_dir, "rvi", ds)
            _report_row(report, ds, "rvi", rvi, "" if not rvi.empty else "RVI недоступен (нужен --rvi-csv)")
        if "rates" in tables:
            rates = collect_rates(client, ds, args.rates_csv, cbr=getattr(args, "_cbr_cache", None))
            save_partition(rates, out_dir, "rates", ds)
            _report_row(report, ds, "rates", rates, "" if not rates.empty else "нет источника ставок (CBR/CSV)")
        d += timedelta(days=1)
    _write_report(out_dir, report)


def run_live(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    out_dir = Path(args.out)
    now = _now_msk()
    ds = now.date().isoformat()
    log.info("live-срез %s, фаза клиринга: %s (МСК)", now.strftime("%Y-%m-%d %H:%M:%S"), snapshot_phase(now))
    _, _, series_dir = _load_directories(client, config)
    assetcodes = [a.strip() for a in (args.assets or "").split(",") if a.strip()] or None
    report: list[dict] = []
    fut = pd.DataFrame(columns=FUTURES_SCHEMA)
    if "futures" in args.tables:
        fut = collect_futures_live(client, config, assetcodes)
        fut = apply_liquidity_filters(fut, config)
        fut = _finalize_futures(fut)
        group_and_save(fut, out_dir, "futures_snapshot", ds, "underlying_asset", True, args.force)
        log_coverage("futures_snapshot", ds, fut)
        _report_row(report, ds, "futures_snapshot", fut)
    if "options" in args.tables:
        opts = collect_options_live(client, config, pd.DataFrame(), series_dir, assetcodes)
        opts = apply_liquidity_filters(opts, config)
        if fut.empty and "futures" not in args.tables:
            fut = collect_futures_live(client, config, assetcodes)
        opts = map_option_to_future(opts, fut)
        opts = _finalize_options(opts)
        group_and_save(opts, out_dir, "options_snapshot", ds, "underlying_asset", True, args.force)
        log_coverage("options_snapshot", ds, opts)
        _report_row(report, ds, "options_snapshot", opts)
    if "spot" in args.tables:
        spot = collect_spot_history(client, ds, config)
        save_partition(spot, out_dir, "underlying_spot", ds)
        _report_row(report, ds, "underlying_spot", spot)
    if "rvi" in args.tables:
        rvi = collect_rvi(client, ds, getattr(args, "rvi_csv", None))
        save_partition(rvi, out_dir, "rvi", ds)
        _report_row(report, ds, "rvi", rvi)
    if "rates" in args.tables:
        r = collect_rates(client, ds, args.rates_csv, cbr=getattr(args, "_cbr_cache", None))
        save_partition(r, out_dir, "rates", ds)
        _report_row(report, ds, "rates", r)
    _write_report(out_dir, report)


def _write_report(out_dir: Path, report: list[dict]) -> None:
    """Сводка прогона: пропущенные дни и причины — в run_report.csv + компактный вывод в лог."""
    if not report:
        return
    out_dir.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(report, columns=["trade_date", "table", "rows", "liquid_rows", "status", "reason"])
    path = out_dir / "run_report.csv"
    frame.to_csv(path, index=False, encoding="utf-8")
    skipped = frame[frame["status"] == "skipped"]
    log.info("Сводка прогона -> %s: строк таблиц %d, пропусков %d", path, len(frame), len(skipped))
    for r in skipped.itertuples(index=False):
        log.warning("пропущено: %s %s — %s", r.trade_date, r.table, r.reason or "нет данных")


# ---------------------------------------------------------------- selftest (офлайн)
def selftest() -> None:
    # --- коды фьючерсов (реальные SECID)
    cases_fut = [("RIH6", "RI", "2026-03-31", "2026-01-05"), ("SiZ4", "Si", "2024-12-31", "2024-06-03"),
                 ("GMKR6", "GMKR", None, "2026-01-05"), ("BRJ6", "BR", "2026-04-30", "2026-01-05"),
                 ("SiH6_2016", "Si", "2016-03-31", "2016-01-01")]
    for code, asset, exp, ref in cases_fut:
        asset_got, exp_got = parse_future_code(code, ref)
        assert asset_got == asset, f"{code}: {asset_got} != {asset}"
        assert exp_got == exp, f"{code}: {exp_got} != {exp}"

    # --- коды опционов: реальные SECID с рынка (проверено по данным ISS/биржевой документации)
    # краткий формат FORTS: {префикс}{страйк}[K]{месяц A-L call / M-X put}{год}[недельная]
    o = parse_option_code("Si72500BC4", "2024-01-15")   # Si, B=марж., C=мар call, страйк 72500, 2024
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("Si", "CALL", 72500.0), o
    assert o["expiration_date"] == "2024-03-21" and o["contract_kind_hint"] == "margined_futures", o  # 3-й чт мар 2024
    o = parse_option_code("RI120000BL5D", "2025-11-03")  # L=дек call, 5=2025, D=4-я неделя
    assert (o["underlying_asset"], o["callput"], o["strike"], o["is_weekly"]) == ("RI", "CALL", 120000.0, True), o
    assert o["expiration_date"] == "2025-12-25", o       # 4-й четверг дек 2025
    o = parse_option_code("GD3600BL6", "2026-01-12")     # золото: дек-2026 call
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("GD", "CALL", 3600.0), o
    o = parse_option_code("GD3600BX6", "2026-01-12")     # X=дек put
    assert o["callput"] == "PUT", o
    o = parse_option_code("GZ18000BL2", "2022-10-03")    # Газпром фьюч.: дек-2022 call, страйк в пунктах фьючерса
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("GZ", "CALL", 18000.0), o
    assert o["expiration_date"].startswith("2022-12"), o
    o = parse_option_code("GZ18000BX2", "2022-10-03")
    assert o["callput"] == "PUT", o
    o = parse_option_code("SR29000BA5D", "2025-01-10")   # SBRF фьюч.: янв-2025 call, недельная D; экспирация по коду = 4-й чт (реальная — среда 22.01, см. README)
    assert (o["underlying_asset"], o["callput"], o["strike"], o["is_weekly"]) == ("SR", "CALL", 29000.0, True), o
    assert o["expiration_date"] == "2025-01-23", o
    o = parse_option_code("Si22300I8_2008", "2008-01-15")  # до ~2009 без буквы K: I=сен call
    assert (o["underlying_asset"], o["callput"], o["strike"], o["settlement_letter"]) == ("Si", "CALL", 22300.0, None), o
    assert o["expiration_date"].startswith("2008-09"), o
    o = parse_option_code("GZ140CD6D", "2026-04-01")     # премиальный GAZP: C=премиум, D=апр call, 6=2026, D=4-я неделя -> среда 22.04.2026 (пример MOEX one-pager)
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("GZ", "CALL", 140.0), o
    assert o["contract_kind_hint"] == "premium" and o["expiration_date"] == "2026-04-22", o
    o = parse_option_code("GAZPP220426CE140")            # длинный код: точная экспирация 22.04.2026
    assert (o["callput"], o["strike"], o["expiration_date"], o["contract_kind_hint"]) == \
        ("CALL", 140.0, "2026-04-22", "premium"), o
    # BL/BR: это НЕ call/put-суффиксы. BL = маржир. + дек-call, BR = маржир. + июн-put (месячная буква решает)
    o = parse_option_code("GZRH6 25000BL", "2026-01-12")
    assert (o["callput"], o["strike"]) == ("CALL", 25000.0), o
    o = parse_option_code("GZRH6 25000BR", "2026-01-12")
    assert o["callput"] == "PUT", o
    o = parse_option_code("RI170500.CALL")               # легаси
    assert o["callput"] == "CALL" and o["code_format"] == "legacy", o

    # --- типы серий: недельная буква > справочник > эвристика
    assert series_type_of("2026-06-18", "2026-05-01") == "quarterly"
    assert series_type_of("2026-06-18", "2026-05-01", weekly_letter="B") == "weekly"
    assert series_type_of("2026-06-18", "2026-05-01", directory_type="monthly") == "monthly"
    assert series_type_of("2026-06-10", "2026-06-05") == "weekly"      # эвристика последнего резерва
    assert era_of("2022-09-15", {}) == "2022_stress"
    assert canonical_asset("RTS") == "RI" and canonical_asset("Si") == "Si"

    # --- фазы клиринга
    assert snapshot_phase(datetime(2026, 1, 12, 18, 30)) == "day_session_after_clearing"
    assert snapshot_phase(datetime(2026, 1, 12, 18, 55)) == "evening_clearing"
    assert snapshot_phase(datetime(2026, 1, 12, 14, 2)) == "day_clearing"
    assert snapshot_phase(datetime(2026, 1, 12, 10, 0)) == "morning_session"

    # --- фильтры ликвидности (delta — по модулю: у путов дельта отрицательна)
    df = pd.DataFrame({"num_trades": [5, 0], "volume_today": [100, 0], "open_positions": [10, 0],
                       "settle_price": [1.0, None], "best_bid": [float("nan")] * 2, "best_ask": [float("nan")] * 2,
                       "delta": [-0.4, float("nan")], "expiration_date": ["2026-03-31", "2026-03-31"],
                       "trade_date": ["2026-03-01", "2026-03-01"]})
    fl = apply_liquidity_filters(df, {})
    assert list(fl["is_liquid"]) == [True, False] and "is_near_expiry" in fl.columns
    print("selftest OK")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default="ddpm_ivs_dataset_spec.yaml")
    ap.add_argument("--mode", choices=["eod", "live"], default="eod")
    ap.add_argument("--from", dest="from_date", default=None)
    ap.add_argument("--till", dest="till_date", default=None)
    ap.add_argument("--tables", default="options,futures,spot,rvi,rates",
                    help="подмножество: options,futures,spot,rvi,rates (iv добавляет таблица iv_snapshot)")
    ap.add_argument("--assets", default=None,
                    help="ASSETCODE через запятую (Si,RTS,BR,...): запросы истории/доски по этим активам")
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--rates-csv", default=None, help="CSV с колонками date,ruonia,key_rate (% годовых)")
    ap.add_argument("--rvi-csv", default=None, help="CSV с колонками date,rvi_value (fallback для RVI)")
    ap.add_argument("--no-cbr", action="store_true", help="не ходить в SOAP Банка России за ставками")
    ap.add_argument("--force", action="store_true", help="совместимость: партиции и так перезаписываются атомарно")
    ap.add_argument("--selftest", action="store_true", help="офлайн-проверка парсеров и фильтров")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    if args.selftest:
        selftest()
        return

    if args.mode == "eod" and not args.from_date:
        ap.error("--mode eod требует --from")
    args.till_date = args.till_date or args.from_date
    config = load_config(args.config)
    args.tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    client_kwargs: dict[str, Any] = {}
    ca_bundle = os.environ.get("MOEX_ISS_CA")
    if ca_bundle:
        import ssl
        ctx = ssl.create_default_context(cafile=ca_bundle)
        client_kwargs["ssl_context"] = ctx
    client = ISSClient(**client_kwargs)
    if args.mode == "live":
        run_live(client, args, config)
    else:
        run_eod(client, args, config)
    log.info("Готово. Данные: %s", args.out)


if __name__ == "__main__":
    main()
