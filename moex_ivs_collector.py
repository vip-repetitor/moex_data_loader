#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
moex_ivs_collector.py — сборщик EOD-данных с MOEX ISS для датасета DDPM-генератора IVS.
Схема полей: ddpm_ivs_dataset_spec.yaml (блоки tables, data_quality, calendar_reference).

Режимы работы:
  --mode eod   : исторические срезы по датам (история: settle, объём, число сделок, OI).
                 bid/ask, IV и греки в истории ISS недоступны -> NaN (см. YAML: их даёт только
                 live-срез или опционный калькулятор).
  --mode live  : текущий срез доски (bid/ask, теорцена, IV, греки) — запускать по расписанию
                 в фиксированное время (например 18:30 мск), опционально и фьючерсы, и опционы
                 в одном прогоне — время среза записывается в колонку snapshot_time.

Примеры:
  python moex_ivs_collector.py --config ddpm_ivs_dataset_spec.yaml --from 2024-01-01 --till 2024-12-31
  python moex_ivs_collector.py --mode live --tables options futures spot rvi
  python moex_ivs_collector.py --selftest          # офлайн-проверка парсеров без сети

Зависимости: pandas (обязательно), pyarrow (для parquet; иначе CSV), PyYAML (для конфига).
Сеть: не используется в selftest.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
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

# ---------------------------------------------------------------- константы предметной области
FUT_MONTH_LETTERS = dict(F=1, G=2, H=3, J=4, K=5, M=6,
                         N=7, Q=8, U=9, V=10, X=11, Z=12)
FUT_YEAR_DIGITS = {d: 2020 + d for d in range(10)}   # '0'->2020 ... '9'->2029

FUT_RE = re.compile(r"^([A-Z]+?)(\d)?([FGHJKMNQUVXZ])?(\d)$")
OPT_MODERN_RE = re.compile(r"^([A-Z]+?)(\d{6})([CP])[A-Z]?(\d+)$")  # Si250805CA5 / RI250940PA35
OPT_LEGACY_RE = re.compile(r"^([A-Z0-9]+)\.(CALL|PUT)$")          # RI170500.CALL
OPT_SPACED_RE = re.compile(r"^([A-Z0-9]+)\s+(\d+)\s*(BL|BR|CALL|PUT)$")  # GZRH6 25000BL

# Кандидаты эндпоинтов (пробуются по порядку; первый ответивший используется).
RVI_PATHS = [
    "history/engines/statistics/markets/index/analytics/RV1OH",
    "history/engines/stock/markets/index/boards/SNDX/securities/RVI",
    "statistics/engines/index/markets/volatility/indexes/RVI",
]
RUONIA_PATHS = [
    "statistics/engines/money/markets/ruonia",
    "statistics/engines/money/markets/rates",
]
OPTIONS_BOARD_PATHS = [
    "derivative/optionsmarkets/options",
    "engines/futures/markets/options/securities",
]
OPTIONS_HISTORY_PATH = "history/engines/futures/markets/options/securities"
FUTURES_HISTORY_PATH = "history/engines/futures/markets/forts/securities"
FUTURES_MARKETDATA_PATH = "engines/futures/markets/forts/securities"
OPTIONS_DIRECTORY_PATH = "engines/futures/markets/options/securities"

# Политика контрактов по умолчанию (можно переопределить в YAML: contract_policy).
# margined_futures — маржируемый американский на фьючерс (Black-76);
# premium — премиальный европейский (Black-76 по споту + дисконтирование).
CONTRACT_POLICY = {
    "Si":      ("margined_futures", "american"),
    "RI":      ("margined_futures", "american"),
    "CR":      ("premium",          "european"),
    "BR":      ("margined_futures", "american"),
    "GZ":      ("margined_futures", "american"),
    "GMKR":    ("margined_futures", "american"),
    "SBER":    ("margined_futures", "american"),
}
DEFAULT_POLICY = ("margined_futures", "american")

# Условия (conditioning) — базовые активы. Дозаполняется из YAML: spot_sources.
SPOT_SOURCES = [
    {"ticker": "IMOEX",   "path": "history/engines/stock/markets/index/boards/SNDX/securities/IMOEX"},
    {"ticker": "RTSI",    "path": "history/engines/stock/markets/index/boards/RTSI/securities/RTSI"},
    {"ticker": "USDRUBF", "path": "history/engines/forex/markets/currencies/boards/CETS/securities/USDRUBF"},
    {"ticker": "EURRUBF", "path": "history/engines/forex/markets/currencies/boards/CETS/securities/EURRUBF"},
    {"ticker": "CNYRUBF", "path": "history/engines/forex/markets/currencies/boards/CETS/securities/CNYRUBF"},
]

# Фильтры ликвидности из data_quality.filters (YAML).
LIQUIDITY_DEFAULTS = {
    "min_num_trades": 1,
    "min_volume": 1,
    "min_open_interest": 0,
    "max_spread_frac": 0.5,          # спред к середине, доля
    "delta_min": 0.05,               # применяется, только если дельта есть (live)
    "delta_max": 0.95,
}
TENOR_DEFAULTS = {"near_drop_days": 7}   # серии с DTE <= порога помечаются is_near_expiry

NUMERIC_OPTIONS = ["STRIKE", "best_bid", "best_ask", "last_price", "settle_price",
                   "theor_price", "iv_exchange", "delta", "gamma", "vega", "theta"]
NUMERIC_FUTURES = ["best_bid", "best_ask", "last_price", "settle_price", "open", "high", "low", "close"]

OPTIONS_SCHEMA = [
    "trade_date", "secid", "shortname", "underlying_future", "underlying_asset",
    "callput", "strike", "expiration_date", "series_type", "contract_kind", "exercise_style",
    "best_bid", "best_ask", "last_price", "last_trade_time", "theor_price", "iv_exchange",
    "delta", "gamma", "vega", "theta", "num_trades", "volume_today", "open_positions",
    "settle_price", "snapshot_time", "era", "is_halted", "is_liquid",
]
FUTURES_SCHEMA = ["trade_date", "secid", "shortname", "best_bid", "best_ask", "last_price",
                  "settle_price", "open", "high", "low", "close", "volume_today", "num_trades",
                  "open_positions", "expiration_date", "underlying_asset", "snapshot_time", "era"]


# ---------------------------------------------------------------- ISS-клиент
@dataclass
class ISSClient:
    base_url: str = ISS_BASE
    min_interval: float = MIN_INTERVAL_S
    timeout: int = 30
    retries: int = MAX_RETRIES
    _last_call: float = field(default=0.0, repr=False)

    def _throttle(self) -> None:
        now = time.monotonic()
        wait = self.min_interval - (now - self._last_call)
        if wait > 0:
            time.sleep(wait)
        self._last_call = time.monotonic()

    def get_json(self, path: str, params: dict | None = None, retries: int | None = None) -> dict:
        """GET одного эндпоинта ISS с ретраями и бэкоффом."""
        retries = self.retries if retries is None else retries
        url = self.base_url + path.lstrip("/")
        if params:
            url += "?" + urllib.parse.urlencode(params)
        last_err: Exception | None = None
        for attempt in range(retries):
            self._throttle()
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "ivs-collector/1.0"})
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as e:
                # 429/5xx — ретраи с бэкоффом; 4xx без ретраев — ошибка запроса
                if e.code < 500 and e.code != 429:
                    raise
                last_err = e
            except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as e:
                last_err = e
            time.sleep(min(2 ** attempt, 30))
        raise RuntimeError(f"ISS недоступен после {retries} попыток: {url} ({last_err})")

    def get_paginated(self, path: str, params: dict | None = None) -> dict[str, list]:
        """Исторические эндпоинты отдают максимум 100 строк; склеиваем страницы в один блок."""
        params = dict(params or {})
        cols: list[str] | None = None
        rows: list[list] = []
        start = 0
        while True:
            params["start"] = start
            js = self.get_json(path, params)
            blocks = {k: v for k, v in js.items()
                      if isinstance(v, dict) and "columns" in v and isinstance(v.get("data"), list)}
            if not blocks:
                return {}
            name, block = next(iter(blocks.items()))
            bcols = block["columns"]
            cols = cols or bcols
            if bcols != cols:
                raise RuntimeError(f"Схема колонок изменилась между страницами: {path}")
            rows.extend(block["data"])
            cursor = js.get(name + ".cursor", {})
            total = cursor.get("TOTAL", len(rows))
            index = cursor.get("INDEX", start)
            if index + len(block["data"]) >= total or not block["data"]:
                return {name: {"columns": cols, "rows": rows}}
            start += len(block["data"])

    def try_paths(self, paths: list[str], params: dict | None = None) -> tuple[str | None, dict]:
        """Пробует список эндпоинтов-кандидатов; возвращает (сработавший путь, блок)."""
        for path in paths:
            try:
                js = self.get_json(path, params)
            except (RuntimeError, urllib.error.HTTPError):
                continue
            blocks = {k: v for k, v in js.items()
                      if isinstance(v, dict) and "columns" in v and v.get("data")}
            if blocks:
                return path, js
        return None, {}


# ---------------------------------------------------------------- парсеры кодов инструментов
def parse_future_code(code: str) -> tuple[str | None, str | None]:
    """Код фьючерса FORTS ('RIH6', 'SiZ4', 'GMKR6') -> (актив, дата экспирации ~конец месяца).

    Некоторые контракты кодируются без буквы месяца (GMKR6) — экспирацию тогда None,
    её точнее даст колонка EXPIREDATE истории/справочника (скрипт использует её в первую очередь).
    Приближение 'последний день месяца' годится только для связки опцион-серия.
    """
    raw = code.strip()
    m = FUT_RE.match(raw.upper())
    if not m:
        return None, None
    asset = raw[:len(m.group(1))]      # регистр актива как в коде (Si, RI, GMKR...)
    _, month_l, y = m.group(2), m.group(3), m.group(4)
    try:
        year = FUT_YEAR_DIGITS[int(y)]
    except (KeyError, ValueError):
        return None, None
    if not month_l:
        return asset, None
    month = FUT_MONTH_LETTERS[month_l]
    last_day = [31, 29 if year % 4 == 0 and (year % 100 != 0 or year % 400 == 0) else 28,
                31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1]
    return asset, f"{year:04d}-{month:02d}-{last_day:02d}"


def parse_option_code(code: str) -> dict[str, Any]:
    """Код опциона -> словарь с underlying/callput/strike/expiration (где парсится).

    Современный формат: {Asset}{YYMMDD}{C|P}{strike}, напр. Si250805CA5.
    Легаси: {Contract}.{CALL|PUT}, напр. RI170500.CALL — экспирацию берём из справочника.
    """
    raw = code.strip()
    m = OPT_MODERN_RE.match(raw.upper())
    if m:
        asset = raw[:len(m.group(1))]
        ymd, cp, strike = m.group(2), m.group(3), m.group(4)
        return {"underlying_asset": asset, "callput": "CALL" if cp == "C" else "PUT",
                "strike": float(strike),
                "expiration_date": f"20{ymd[:2]}-{ymd[2:4]}-{ymd[4:6]}", "code_format": "modern"}
    m = OPT_SPACED_RE.match(raw)
    if m:
        base, strike, kind = m.groups()
        # Внимание: соответствие BL/BR стандартное BR=CALL, BL=PUT, но сверяйте
        # с CALLPUT справочника — он перекрывает парсер (enrichment в collect_*).
        return {"underlying_asset": re.match(r"^[A-Z]+", base).group(0) if re.match(r"^[A-Z]+", base) else None,
                "callput": "CALL" if kind in ("BR", "CALL") else "PUT",
                "strike": float(strike), "expiration_date": None, "code_format": "spaced"}
    m = OPT_LEGACY_RE.match(raw)
    if m:
        base, kind = m.groups()
        return {"underlying_asset": re.match(r"^[A-Z]+", base).group(0) if re.match(r"^[A-Z]+", base) else None,
                "callput": kind, "strike": _strike_from_tail(base), "expiration_date": None,
                "code_format": "legacy"}
    return {"underlying_asset": None, "callput": None, "strike": None,
            "expiration_date": None, "code_format": "unknown"}


def _strike_from_tail(base: str) -> float | None:
    digits = re.findall(r"\d+$", base)
    return float(digits[-1]) if digits else None


def series_type_of(expiration: str | None, trade_date: str) -> str:
    """Эвристика серии по дате экспирации: quarterly = март/июнь/сентябрь/декабрь,
    weekly = до экспирации <= 7 дней, иначе monthly. Уточняется по справочнику серий."""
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
    year = int(d[:4])
    if year <= 2013:
        return "pre2014"
    if year == 2022:
        return "2022_stress"
    if year == 2024 or year == 2025:
        return "2024_2025"
    return str(year)


# ---------------------------------------------------------------- конверсия блоков ISS -> DataFrame
def block_to_df(iss_json: dict, prefer: list[str] | None = None) -> pd.DataFrame:
    """Первый непустой блок (или указанный) -> DataFrame с колонками ISS."""
    if prefer:
        for name in prefer:
            if name in iss_json and iss_json[name].get("data"):
                return _df(iss_json[name])
    for name, block in iss_json.items():
        if isinstance(block, dict) and "columns" in block and block.get("data"):
            return _df(block)
    return pd.DataFrame()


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


# ---------------------------------------------------------------- сбор таблиц
def collect_options_history(client: ISSClient, d: str, directory: pd.DataFrame,
                            config: dict) -> pd.DataFrame:
    """EOD-срез опционов: /iss/history/.../options/securities?date=YYYY-MM-DD (постранично)."""
    js = client.get_paginated(OPTIONS_HISTORY_PATH, {"date": d, "limit": PAGE_SIZE})
    if not js:
        log.info("%s: опционная история пуста (выходной?)", d)
        return pd.DataFrame(columns=OPTIONS_SCHEMA)
    df = block_to_df(js)
    if df.empty:
        return pd.DataFrame(columns=OPTIONS_SCHEMA)

    out = pd.DataFrame({"trade_date": d, "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})

    col_settle = pick(df, "SETTLEPRICE", "SETTLEMENTPRICE", "SETTLEMENT")
    out["settle_price"] = to_num(df[col_settle]) if col_settle else float("nan")
    col_vol = pick(df, "VOLTODAY", "VOLUME")
    out["volume_today"] = to_num(df[col_vol]) if col_vol else float("nan")
    col_tr = pick(df, "NUMTRADES", "TRADES")
    out["num_trades"] = to_num(df[col_tr]) if col_tr else float("nan")
    col_oi = pick(df, "OPENPOSITIONS", "OPENINTEREST")
    out["open_positions"] = to_num(df[col_oi]) if col_oi else float("nan")
    for c in ["best_bid", "best_ask", "last_price", "last_trade_time", "theor_price",
              "iv_exchange", "delta", "gamma", "vega", "theta"]:
        out[c] = float("nan")   # в истории ISS этих полей нет; их даёт live-срез/калькулятор

    # парсинг кодов + обогащение справочником (STRIKE/CALLPUT/экспирация надёжнее из него)
    parsed = out["secid"].map(lambda s: parse_option_code(str(s))).apply(pd.Series)
    dirinfo = pd.DataFrame()
    if not directory.empty:
        dirinfo = directory.set_index("SECID").reindex(out["secid"])
    out["underlying_asset"] = dirinfo.get("ASSETCODE", parsed["underlying_asset"]) if "ASSETCODE" in dirinfo.columns else parsed["underlying_asset"]
    out["callput"] = dirinfo.get("CALLPUT", parsed["callput"]) if "CALLPUT" in dirinfo.columns else parsed["callput"]
    exp_from_dir = dirinfo.get("EXPIREDATE") if "EXPIREDATE" in dirinfo.columns else None
    out["expiration_date"] = exp_from_dir if exp_from_dir is not None else parsed["expiration_date"]
    strike_from_dir = dirinfo.get("STRIKE") if "STRIKE" in dirinfo.columns else None
    out["strike"] = to_num(strike_from_dir) if strike_from_dir is not None else parsed["strike"]
    out["strike"] = out["strike"].fillna(parsed["strike"])
    out["expiration_date"] = out["expiration_date"].fillna(parsed["expiration_date"])

    pol = out["underlying_asset"].map(lambda a: contract_policy_of(a, config)).apply(pd.Series)
    out["contract_kind"], out["exercise_style"] = pol[0], pol[1]
    out["series_type"] = out["expiration_date"].map(lambda e: series_type_of(e, d))
    out["snapshot_time"] = "18:30:00 MSK"    # EOD-срез: время фиксируется политикой из YAML
    out["era"] = out["trade_date"].map(lambda t: era_of(t, config))
    out["is_halted"] = (out["num_trades"].fillna(0) == 0)
    return _finalize_options(out)


def _finalize_options(df: pd.DataFrame) -> pd.DataFrame:
    df = df.reindex(columns=OPTIONS_SCHEMA)
    for c in NUMERIC_OPTIONS + ["num_trades", "volume_today", "open_positions"]:
        df[c] = to_num(df[c])
    return df


def apply_liquidity_filters(df: pd.DataFrame, config: dict) -> pd.DataFrame:
    """data_quality.filters.liquidity: помечает is_liquid, не удаляет строки."""
    liq = {**LIQUIDITY_DEFAULTS, **(config.get("liquidity") or {})} if config else LIQUIDITY_DEFAULTS
    ok = pd.Series(True, index=df.index)
    ok &= df["num_trades"].fillna(0) >= liq["min_num_trades"]
    ok &= df["volume_today"].fillna(0) >= liq["min_volume"]
    if "open_positions" in df.columns:
        ok &= df["open_positions"].fillna(0) >= liq["min_open_interest"]
    ok &= df["settle_price"].notna() | df["best_bid"].notna() | df["best_ask"].notna()
    if df["best_bid"].notna().any() and df["best_ask"].notna().any():
        mid = (df["best_bid"] + df["best_ask"]) / 2
        spread = (df["best_ask"] - df["best_bid"]) / mid.replace(0, float("nan"))
        ok &= (spread <= liq["max_spread_frac"]) | spread.isna()
    if "delta" in df.columns and df["delta"].notna().any():
        ok &= df["delta"].between(liq["delta_min"], liq["delta_max"]) | df["delta"].isna()
    near = TENOR_DEFAULTS["near_drop_days"]
    if "expiration_date" in df.columns and "trade_date" in df.columns:
        dte = (pd.to_datetime(df["expiration_date"], errors="coerce")
               - pd.to_datetime(df["trade_date"], errors="coerce")).dt.days
        df["dte"] = dte
        df["is_near_expiry"] = dte.fillna(9999) <= near
    df["is_liquid"] = ok
    return df


def collect_futures_history(client: ISSClient, d: str, config: dict) -> pd.DataFrame:
    """EOD-срез фьючерсов всех серий: /iss/history/.../forts/securities?date=..."""
    js = client.get_paginated(FUTURES_HISTORY_PATH, {"date": d, "limit": PAGE_SIZE})
    if not js:
        return pd.DataFrame(columns=FUTURES_SCHEMA)
    df = block_to_df(js)
    if df.empty:
        return pd.DataFrame(columns=FUTURES_SCHEMA)

    out = pd.DataFrame({"trade_date": d, "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    for name, cands in [("settle_price", ["SETTLEPRICE", "SETTLEMENTPRICE"]),
                        ("open", ["OPEN"]), ("high", ["HIGH"]), ("low", ["LOW"]),
                        ("volume_today", ["VOLTODAY", "VOLUME"]), ("num_trades", ["NUMTRADES"]),
                        ("open_positions", ["OPENPOSITIONS", "OPENINTEREST"])]:
        col = pick(df, *cands)
        out[name] = to_num(df[col]) if col else float("nan")
    parsed = out["secid"].map(lambda s: parse_future_code(str(s))).apply(pd.Series)
    col_exp = pick(df, "EXPIREDATE", "EXPIRATIONDATE")
    out["expiration_date"] = df[col_exp] if col_exp else parsed[1]
    out["expiration_date"] = out["expiration_date"].fillna(parsed[1])
    out["underlying_asset"] = parsed[0]
    for c in ["best_bid", "best_ask", "last_price"]:
        out[c] = float("nan")   # в истории нет; live-срез дополнит
    out["snapshot_time"] = "18:30:00 MSK"
    out["era"] = out["trade_date"].map(lambda t: era_of(t, config))
    df_out = out.reindex(columns=FUTURES_SCHEMA)
    for c in NUMERIC_FUTURES + ["volume_today", "num_trades", "open_positions"]:
        df_out[c] = to_num(df_out[c])
    return df_out


def map_option_to_future(options: pd.DataFrame, futures: pd.DataFrame) -> pd.DataFrame:
    """option_to_future_map: для маржируемых опционов — ближайший фьючерс той же серии
    с экспирацией >= экспирации опциона (эвристика; уточнить по справочнику спецификаций)."""
    if options.empty or futures.empty:
        return options.assign(underlying_future=None)
    fut = futures[["underlying_asset", "expiration_date", "secid"]].dropna()
    fut = fut.sort_values("expiration_date")
    groups = {a: g[["expiration_date", "secid"]].reset_index(drop=True) for a, g in fut.groupby("underlying_asset")}

    def find(row) -> str | None:
        g = groups.get(row.get("underlying_asset"))
        if g is None:
            return None
        exp = row.get("expiration_date")
        if not exp:
            return g["secid"].iloc[0] if len(g) else None
        nxt = g[g["expiration_date"] >= exp]
        return nxt["secid"].iloc[0] if len(nxt) else None

    options = options.copy()
    options["underlying_future"] = options.apply(find, axis=1)
    return options


def collect_spot_history(client: ISSClient, d: str, config: dict) -> pd.DataFrame:
    """underlying_spot: OHLC базовых активов из YAML spot_sources (или SPOT_SOURCES)."""
    sources = (config.get("spot_sources") or SPOT_SOURCES) if config else SPOT_SOURCES
    frames = []
    for src in sources:
        try:
            js = client.get_paginated(src["path"], {"date": d, "limit": PAGE_SIZE})
        except (RuntimeError, urllib.error.HTTPError) as e:
            log.warning("spot %s: %s", src["ticker"], e)
            continue
        df = block_to_df(js)
        if df.empty:
            continue
        out = pd.DataFrame({"trade_date": d, "ticker": src["ticker"]})
        for name, cands in [("open", ["OPEN"]), ("high", ["HIGH"]), ("low", ["LOW"]),
                            ("close", ["CLOSE"]), ("volume", ["VOLUME", "VALTODAY"]),
                            ("num_trades", ["NUMTRADES"])]:
            col = pick(df, *cands)
            out[name] = to_num(df[col]) if col else float("nan")
        frames.append(out)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def collect_rvi(client: ISSClient, d: str) -> pd.DataFrame:
    """rvi_value на дату. Эндпоинт пробуется из списка кандидатов RVI_PATHS."""
    path, js = client.try_paths(RVI_PATHS, {"date": d, "limit": PAGE_SIZE})
    if path is None:
        log.warning("RVI: ни один из эндпоинтов-кандидатов не ответил; см. YAML rvi.history_since")
        return pd.DataFrame()
    df = block_to_df(js)
    val_col = pick(df, "CLOSE", "VALUE", "RVI", "LAST")
    out = pd.DataFrame({"trade_date": d,
                        "rvi_value": to_num(df[val_col]) if val_col else float("nan"),
                        "source_path": path})
    return out


def collect_rates(client: ISSClient, d: str, rates_csv: str | None) -> pd.DataFrame:
    """rates: RUONIA (кандидаты ISS), ключевая ставка и кривая ОФЗ — из ручного CSV
    (поля date,ruonia,key_rate; кривая — словарь tenor->yield в том же CSV при желании)."""
    path, js = client.try_paths(RUONIA_PATHS, {"date": d})
    ruonia = None
    if path is not None:
        df = block_to_df(js)
        col = pick(df, "VALUE", "CLOSE", "RATE")
        if col:
            s = to_num(df[col]).dropna()
            ruonia = float(s.iloc[0]) if len(s) else None
    key_rate = None
    if rates_csv:
        rf = pd.read_csv(rates_csv, parse_dates=["date"])
        row = rf[rf["date"] == pd.Timestamp(d)]
        if len(row):
            ruonia = ruonia if ruonia is not None else (None if "ruonia" not in row else row["ruonia"].iloc[0])
            key_rate = row["key_rate"].iloc[0] if "key_rate" in row else None
    if ruonia is None and key_rate is None:
        return pd.DataFrame()
    return pd.DataFrame([{"trade_date": d, "ruonia": ruonia, "cb_key_rate": key_rate}])


# ---------------------------------------------------------------- live-режим
def collect_options_live(client: ISSClient, config: dict) -> pd.DataFrame:
    """Текущий срез доски с bid/ask/теорценой/IV/греками. Запускать в фиксированное время
    (18:30 мск) синхронно с фьючерсами — см. snapshot_policy из YAML."""
    path, js = client.try_paths(OPTIONS_BOARD_PATHS, {})
    if path is None:
        log.warning("options live: доска недоступна по кандидатам %s", OPTIONS_BOARD_PATHS)
        return pd.DataFrame()
    df = block_to_df(js)
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    out = pd.DataFrame({"trade_date": datetime.now().date().isoformat(),
                        "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    for name, cands in [("best_bid", ["BESTBID", "BID"]), ("best_ask", ["BESTASK", "ASK"]),
                        ("last_price", ["LASTPRICE", "LAST"]), ("last_trade_time", ["LASTTRADETIME", "UPDATETIME"]),
                        ("theor_price", ["THEORPRICE", "THEORYPRICE"]),
                        ("iv_exchange", ["VOLATILITY", "VOLA", "IV"]), ("strike", ["STRIKE"]),
                        ("expiration_date", ["EXPIREDATE", "EXPIRATIONDATE"]),
                        ("callput", ["CALLPUT", "OPTIONTYPE"]), ("underlying_asset", ["ASSETCODE", "ASSET"])]:
        col = pick(df, *cands)
        out[name] = df[col] if col else float("nan")
    for c in NUMERIC_OPTIONS:
        out[c] = to_num(out[c]) if c in out.columns else float("nan")
    parsed = out["secid"].map(lambda s: parse_option_code(str(s))).apply(pd.Series)
    for c in ["underlying_asset", "callput", "strike", "expiration_date"]:
        out[c] = out[c].fillna(parsed[c])
    pol = out["underlying_asset"].map(lambda a: contract_policy_of(a, config)).apply(pd.Series)
    out["contract_kind"], out["exercise_style"] = pol[0], pol[1]
    out["series_type"] = out["expiration_date"].map(lambda e: series_type_of(e, out["trade_date"].iloc[0]))
    out["snapshot_time"] = now
    out["era"] = out["trade_date"].map(lambda t: era_of(t, config))
    out["is_halted"] = out["best_bid"].isna() & out["best_ask"].isna()
    return _finalize_options(out)


def collect_futures_live(client: ISSClient, config: dict) -> pd.DataFrame:
    """Текущие котировки фьючерсов (marketdata): bid/ask/last — форвард для moneyness."""
    js = client.get_json(FUTURES_MARKETDATA_PATH, {"iss.only": "marketdata"})
    df = block_to_df(js, prefer=["marketdata"])
    if df.empty:
        return pd.DataFrame(columns=FUTURES_SCHEMA)
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    out = pd.DataFrame({"trade_date": datetime.now().date().isoformat(),
                        "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    for name, cands in [("best_bid", ["BESTBID", "BID"]), ("best_ask", ["BESTASK", "ASK"]),
                        ("last_price", ["LASTPRICE", "LAST"])]:
        col = pick(df, *cands)
        out[name] = to_num(df[col]) if col else float("nan")
    parsed = out["secid"].map(lambda s: parse_future_code(str(s))).apply(pd.Series)
    out["expiration_date"] = parsed[1]
    out["underlying_asset"] = parsed[0]
    for c in ["settle_price", "open", "high", "low", "close"]:
        out[c] = float("nan")
    out["snapshot_time"] = now
    out["era"] = out["trade_date"].map(lambda t: era_of(t, config))
    return out.reindex(columns=FUTURES_SCHEMA)


# ---------------------------------------------------------------- сохранение
def save_partition(df: pd.DataFrame, out_dir: Path, table: str, d: str,
                   asset: str | None = None, force: bool = False) -> Path | None:
    """Партиционирование по дате и активу (meta: parquet; иначе CSV-фолбэк)."""
    if df is None or df.empty:
        return None
    parts = [out_dir / table, f"date={d}"]
    if asset:
        parts.append(f"{asset}")
    path = (out_dir.joinpath(*parts) / f"{'_' if asset else ''}{(asset or 'all')}.{ 'parquet' if HAS_PA else 'csv' }")
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and not force:
        log.debug("skip (существует): %s", path)
        return path
    if HAS_PA:
        df.to_parquet(path, index=False)
    else:
        df.to_csv(path, index=False, encoding="utf-8")
        log.warning("pyarrow не установлен — %s сохранён как CSV", path)
    return path


def group_and_save(df: pd.DataFrame, out_dir: Path, table: str, d: str,
                   asset_col: str | None = None, liquid_only: bool = False,
                   force: bool = False) -> int:
    """Сохраняет срез; при asset_col — по активам, плюс отдельный срез is_liquid."""
    n = 0
    if df is None or df.empty:
        return 0
    if liquid_only:
        liq = df[df["is_liquid"].fillna(False)]
        if asset_col and not liq.empty:
            for asset, g in liq.groupby(asset_col):
                if save_partition(g, out_dir, f"{table}_liquid", d, str(asset), force) is not None:
                    n += 1
        elif save_partition(liq, out_dir, f"{table}_liquid", d, None, force) is not None:
            n += 1
    if asset_col:
        for asset, g in df.groupby(asset_col):
            if save_partition(g, out_dir, table, d, str(asset), force) is not None:
                n += 1
    elif save_partition(df, out_dir, table, d, None, force) is not None:
        n += 1
    return n


# ---------------------------------------------------------------- конфиг
def load_config(path: str | None) -> dict:
    if path and Path(path).exists() and yaml is not None:
        with open(path, encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    log.info("YAML-конфиг не найден — работаю со встроенными значениями по умолчанию")
    return {}


# ---------------------------------------------------------------- main
def run_eod(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    out_dir = Path(args.out)
    d0 = date.fromisoformat(args.from_date)
    d1 = date.fromisoformat(args.till_date)
    tables = args.tables
    d = d0
    directory = None
    while d <= d1:
        ds = d.isoformat()
        log.info("=== %s ===", ds)
        futures = pd.DataFrame()
        options = pd.DataFrame()
        if "futures" in tables:
            futures = collect_futures_history(client, ds, config)
            futures = apply_liquidity_filters(futures.assign(best_bid=float("nan"), best_ask=float("nan")), config)
            n = group_and_save(futures, out_dir, "futures_snapshot", ds, "underlying_asset", True, args.force)
            log.info("futures: %d контрактов, %d файлов", len(futures), n)
        if "options" in tables:
            if directory is None:
                js = client.get_json(OPTIONS_DIRECTORY_PATH, {"iss.only": "securities"})
                directory = block_to_df(js, prefer=["securities"])
            options = collect_options_history(client, ds, directory, config)
            options = apply_liquidity_filters(options, config)
            options = map_option_to_future(options, futures)
            n = group_and_save(options, out_dir, "options_snapshot", ds, "underlying_asset", True, args.force)
            log.info("options: %d контрактов, %d файлов", len(options), n)
        if "spot" in tables:
            spot = collect_spot_history(client, ds, config)
            save_partition(spot, out_dir, "underlying_spot", ds, None, args.force)
        if "rvi" in tables:
            rvi = collect_rvi(client, ds)
            save_partition(rvi, out_dir, "rvi", ds, None, args.force)
        if "rates" in tables:
            rates = collect_rates(client, ds, args.rates_csv)
            if rates.empty:
                log.info("rates: нет источника на %s (RUONIA-кандидаты не ответили; CSV не задан)", ds)
            else:
                save_partition(rates, out_dir, "rates", ds, None, args.force)
        d += timedelta(days=1)


def run_live(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    out_dir = Path(args.out)
    ds = datetime.now().date().isoformat()
    if "futures" in args.tables:
        fut = collect_futures_live(client, config)
        fut = apply_liquidity_filters(fut, config)
        log.info("futures live: %d контрактов", len(fut))
        group_and_save(fut, out_dir, "futures_snapshot", ds, "underlying_asset", True, args.force)
    if "options" in args.tables:
        opts = collect_options_live(client, config)
        opts = apply_liquidity_filters(opts, config)
        opts = map_option_to_future(opts, fut if "futures" in args.tables else collect_futures_live(client, config))
        log.info("options live: %d контрактов", len(opts))
        group_and_save(opts, out_dir, "options_snapshot", ds, "underlying_asset", True, args.force)
    if "spot" in args.tables:
        save_partition(collect_spot_history(client, ds, config), out_dir, "underlying_spot", ds)
    if "rvi" in args.tables:
        save_partition(collect_rvi(client, ds), out_dir, "rvi", ds)
    if "rates" in args.tables:
        r = collect_rates(client, ds, args.rates_csv)
        if r.empty:
            log.info("rates: нет источника; используйте --rates-csv (date,ruonia,key_rate)")
        else:
            save_partition(r, out_dir, "rates", ds)


# ---------------------------------------------------------------- selftest (офлайн)
def selftest() -> None:
    cases_fut = [("RIH6", "RI", "2026-03-31"), ("SiZ4", "Si", "2024-12-31"),
                 ("GMKR6", "GMKR", None), ("BRJ6", "BR", "2026-04-30")]
    for code, asset, exp in cases_fut:
        asset_got, exp_got = parse_future_code(code)
        assert asset_got == asset, f"{code}: {asset_got} != {asset}"
        assert exp_got == exp, f"{code}: {exp_got} != {exp}"
    o = parse_option_code("Si250805CA5")
    assert o["underlying_asset"] == "Si" and o["callput"] == "CALL" and o["strike"] == 5.0, o
    o = parse_option_code("RI250940PA35")
    assert o["underlying_asset"] == "RI" and o["callput"] == "PUT", o
    o = parse_option_code("RI170500.CALL")
    assert o["callput"] == "CALL" and o["code_format"] == "legacy", o
    o = parse_option_code("GZRH6 25000BL")
    assert o["underlying_asset"] == "GZRH" and o["callput"] == "PUT" and o["strike"] == 25000.0, o
    assert series_type_of("2026-06-18", "2026-05-01") == "quarterly"
    assert series_type_of("2026-06-10", "2026-06-05") == "weekly"
    assert era_of("2022-09-15", {}) == "2022_stress"
    df = pd.DataFrame({"num_trades": [5, 0], "volume_today": [100, 0], "open_positions": [10, 0],
                       "settle_price": [1.0, None], "best_bid": [float("nan")] * 2, "best_ask": [float("nan")] * 2,
                       "delta": [float("nan")] * 2, "expiration_date": ["2026-03-31", "2026-03-31"],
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
                    help="подмножество: options,futures,spot,rvi,rates")
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--rates-csv", default=None, help="CSV с колонками date,ruonia,key_rate")
    ap.add_argument("--force", action="store_true", help="перезаписывать существующие партиции")
    ap.add_argument("--selftest", action="store_true", help="офлайн-проверка парсеров и фильтров")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    if args.selftest:
        selftest()
        return

    if not args.from_date or not args.till_date:
        if args.mode == "eod":
            ap.error("--mode eod требует --from и --till")
    config = load_config(args.config)
    tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    args.tables = tables
    if args.mode == "live":
        args.tables = tables
        run_live(ISSClient(), args, config)
    else:
        if not args.till_date:
            args.till_date = args.from_date
        run_eod(ISSClient(), args, config)
    log.info("Готово. Данные: %s", args.out)


if __name__ == "__main__":
    main()
