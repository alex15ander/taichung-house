#!/usr/bin/env python3
"""
tools/weekly_moi_refresh.py

全台中實價登錄（買賣趨勢、近一年可比成交、近一年租金）每週自動更新 ETL 管線。
純 Python 標準庫實作，適用於本機與 GitHub Actions 雲端排程。

輸出檔案（驗證通過才原子替換）：
  - data/summary.json      （全台中 29 區＋全區，民國 101 年至今月度彙總）
  - data/summary.js        （前端秒開備援腳本）
  - data/summary.csv       （可匯入試算表的標準 CSV）
  - data/comps-12m.json    （近 12 個月可比成交，供開價合不合理與行政區速查使用）
  - data/rent-12m.json     （近 12 個月台中八區租金統計，供租金查詢與租金合不合理使用）
  - data/refresh-meta.json （最近一次更新摘要中繼檔）

用法：
  python3 tools/weekly_moi_refresh.py                   # 預設增量更新（最近 8 季 + 最新批次）
  python3 tools/weekly_moi_refresh.py --full            # 從 101S1 完整重算所有歷史季別
  python3 tools/weekly_moi_refresh.py --skip-if-unchanged  # 資料無變動時不覆寫（供 CI 使用）
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import os
import re
import ssl
import statistics
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

PING_FACTOR = 3.305785
TAIPEI_TZ = dt.timezone(dt.timedelta(hours=8))

BASE_SEASON_URL = "https://plvr.land.moi.gov.tw/DownloadHistory?type=season&fileName="
BASE_HISTORY_URL = "https://plvr.land.moi.gov.tw/DownloadHistory?type=history&fileName="
BASE_ACTIVE_FILE_URL = "https://plvr.land.moi.gov.tw/Download?fileName="
LIST_SEASON_URL = "https://plvr.land.moi.gov.tw/DownloadSeason_ajax_list"
LIST_HISTORY_URL = "https://plvr.land.moi.gov.tw/DownloadHistory_ajax_list"

TAICHUNG_DISTRICTS = [
    "中區", "東區", "南區", "西區", "北區", "西屯區", "南屯區", "北屯區",
    "豐原區", "東勢區", "大甲區", "清水區", "沙鹿區", "梧棲區", "后里區",
    "神岡區", "潭子區", "大雅區", "新社區", "石岡區", "外埔區", "大安區",
    "烏日區", "大肚區", "龍井區", "霧峰區", "太平區", "大里區", "和平區",
]
TAICHUNG_DISTRICT_SET = set(TAICHUNG_DISTRICTS)

RENT_DISTRICTS = [
    "北屯區", "南區", "西區", "北區", "南屯區", "西屯區", "烏日區", "大里區",
]
RENT_DISTRICT_SET = set(RENT_DISTRICTS)

RENT_TARGETS = ["租賃房屋", "租賃房屋+車位"]
RENT_BUILDING_TYPES = [
    "住宅大樓(11層含以上有電梯)",
    "公寓(5樓含以下無電梯)",
    "套房(1房1廳1衛)",
    "華廈(10層含以下有電梯)",
    "透天厝",
]
RENTAL_TYPES_META = [
    {"id": "all", "label": "全部型態"},
    {"id": "整棟(戶)出租", "label": "整棟（戶）出租"},
    {"id": "獨立套房", "label": "獨立套房"},
    {"id": "分租套房", "label": "分租套房"},
    {"id": "分層出租", "label": "分層出租"},
    {"id": "分租雅房", "label": "分租雅房"},
]
RENTAL_TYPE_IDS = {x["id"] for x in RENTAL_TYPES_META if x["id"] != "all"}

SPECIAL_NOTE_REGEX = re.compile(
    r"親[友屬戚]|二親等|二等親|三親等|關係人|員工|瑕疵|毛胚|增建|未辦保存|畸零地|政府機關|債權|急買急賣|法拍"
)

FULLWIDTH_TRANS = str.maketrans(
    "０１２３４５６７８９ＡＢＣＤＥＦＧＨＩＪＫＬＭＮＯＰＱＲＳＴＵＶＷＸＹＺａｂｃｄｅｆｇｈｉｊｋｌｍｎｏｐｑｒｓｔｕｖｗｘｙｚ－（）",
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-()",
)

ROAD_RE = re.compile(
    r"^([^\d巷弄號]+?(?:大道(?:[一二三四五六七八九十]+段)?|路(?:[一二三四五六七八九十]+段)?|街(?:[一二三四五六七八九十]+段)?))"
)
LANE_FALLBACK_RE = re.compile(r"^([^\d弄號]+?巷)")


REQUIRED_SALES_HEADERS = ("鄉鎮市區", "交易標的", "交易年月日", "建物型態", "建物移轉總面積平方公尺", "總價元")
REQUIRED_RENT_HEADERS = ("鄉鎮市區", "交易標的", "租賃年月日", "建物型態", "建物總面積平方公尺", "總額元", "出租型態")


def make_ssl_context() -> ssl.SSLContext:
    """使用標準驗證 TLS（絕不關閉憑證與主機名驗證）。若系統憑證不足可自動載入 certifi。"""
    try:
        import certifi  # type: ignore
        ctx = ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        ctx = ssl.create_default_context()
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


def validate_moi_csv_bytes(fname: str, content: bytes) -> None:
    """驗證下載的內政部 CSV 非空、非 HTML 錯誤頁，且含必要官方欄位。"""
    if not content or len(content) < 100 or content.lstrip().startswith(b"<"):
        raise RuntimeError(f"內政部檔案 {fname} 內容異常（過短或回傳 HTML）")
    first_line = content.splitlines()[0].decode("utf-8-sig", errors="ignore")
    cols = {c.strip() for c in next(csv.reader([first_line]))}
    required = REQUIRED_SALES_HEADERS if fname.endswith("_a.csv") else REQUIRED_RENT_HEADERS
    missing = [c for c in required if c not in cols]
    if missing:
        raise RuntimeError(f"內政部檔案 {fname} 缺少必要欄位：{', '.join(missing)}")


def http_get_bytes(url: str, timeout: int = 180, retries: int = 3) -> bytes:
    ctx = make_ssl_context()
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (compatible; TaichungHouseWeeklyETL/1.0)",
            "Accept": "*/*",
        },
    )
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
                chunks: list[bytes] = []
                while True:
                    chunk = resp.read(1024 * 256)
                    if not chunk:
                        break
                    chunks.append(chunk)
                return b"".join(chunks)
        except Exception as exc:
            last_err = exc
            if attempt < retries - 1:
                time.sleep(2.0 * (attempt + 1))
    raise RuntimeError(f"GET failed ({url}): {last_err}")


def season_sort_key(season: str) -> tuple[int, int]:
    return (int(season[:3]), int(season[-1]))


def parse_ym_int(ym: str) -> int:
    y, m = ym.split("/")
    return int(y) * 12 + int(m)


def season_from_ym(ym: str) -> str:
    y, m = ym.split("/")
    q = (int(m) - 1) // 3 + 1
    return f"{int(y)}年第{q}季"


def parse_float(val: str | None, default: float = 0.0) -> float:
    if not val:
        return default
    try:
        return float(str(val).replace(",", "").strip())
    except ValueError:
        return default


def parse_roc_ymd(raw: str) -> tuple[int, int, int] | None:
    s = (raw or "").strip()
    if not s.isdigit() or len(s) < 6 or len(s) > 7:
        return None
    y = int(s[:-4])
    m = int(s[-4:-2])
    d = int(s[-2:])
    if y < 60 or y > 200 or not (1 <= m <= 12) or not (1 <= d <= 31):
        return None
    try:
        dt.date(y + 1911, m, d)
    except ValueError:
        return None
    return (y, m, d)


def parse_roc_ym(raw: str) -> tuple[int, int] | None:
    s = (raw or "").strip()
    if not s.isdigit() or len(s) < 5:
        return None
    if len(s) in (6, 7):
        y = int(s[:-4])
        m = int(s[-4:-2])
    elif len(s) == 5:
        y = int(s[:-2])
        m = int(s[-2:])
    else:
        return None
    if y < 1 or y > 200 or not (1 <= m <= 12):
        return None
    return (y, m)


def quantile_linear(sorted_vals: list[float], q: float) -> float:
    n = len(sorted_vals)
    if n == 0:
        raise ValueError("empty list")
    if n == 1:
        return float(sorted_vals[0])
    pos = q * (n - 1)
    lo = int(pos)
    frac = pos - lo
    if lo + 1 < n:
        return float(sorted_vals[lo] * (1.0 - frac) + sorted_vals[lo + 1] * frac)
    return float(sorted_vals[lo])


def discover_seasons() -> list[str]:
    html = http_get_bytes(LIST_SEASON_URL, timeout=20).decode("utf-8", errors="ignore")
    seasons = sorted(set(re.findall(r'value="([0-9]{3}S[1-4])"', html)), key=season_sort_key)
    if not seasons:
        raise RuntimeError("無法從內政部取得可下載季別清單")
    return seasons


def discover_history_batches() -> list[str]:
    html = http_get_bytes(LIST_HISTORY_URL, timeout=30, retries=3).decode("utf-8", errors="ignore")
    return sorted(set(re.findall(r"downloadLast\('(\d{8})'\)", html)))


def extract_zip_csvs(
    zip_bytes: bytes, wanted_filenames: tuple[str, ...]
) -> dict[str, bytes]:
    if not zip_bytes.startswith(b"PK"):
        return {}
    out: dict[str, bytes] = {}
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        lower_map = {name.lower(): name for name in zf.namelist()}
        for target in wanted_filenames:
            t_low = target.lower()
            matched = lower_map.get(t_low)
            if not matched:
                for k_low, orig in lower_map.items():
                    if k_low.endswith("/" + t_low) or k_low == t_low:
                        matched = orig
                        break
            if matched:
                out[t_low] = zf.read(matched)
    return out


def is_cache_fresh(path: Path, ttl_seconds: float) -> bool:
    if ttl_seconds <= 0 or not path.exists() or path.stat().st_size <= 100:
        return False
    age = time.time() - path.stat().st_mtime
    return 0 <= age <= ttl_seconds


def fetch_season_files(
    season: str,
    cache_dir: Path,
    wanted: tuple[str, ...],
    ttl_seconds: float,
) -> tuple[str, dict[str, Path], str]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    cached_paths: dict[str, Path] = {}
    all_cached = True
    for fname in wanted:
        p = cache_dir / f"{season}_{fname}"
        if is_cache_fresh(p, ttl_seconds):
            try:
                validate_moi_csv_bytes(fname, p.read_bytes())
                cached_paths[fname] = p
                continue
            except Exception:
                pass
        all_cached = False
    if all_cached:
        return season, cached_paths, "cached"

    url = f"{BASE_SEASON_URL}{season}"
    data = http_get_bytes(url, timeout=180, retries=3)
    extracted = extract_zip_csvs(data, wanted)
    missing = [w for w in wanted if w.lower() not in extracted]
    if missing:
        raise RuntimeError(f"季檔 {season} 缺少必要內政部檔案：{', '.join(missing)}")

    saved: dict[str, Path] = {}
    for fname, content in extracted.items():
        validate_moi_csv_bytes(fname, content)
        p = cache_dir / f"{season}_{fname}"
        p.write_bytes(content)
        saved[fname] = p
    return season, saved, "downloaded"


def fetch_history_batch_files(
    batch_id: str,
    cache_dir: Path,
    wanted: tuple[str, ...],
) -> tuple[str, dict[str, Path], str]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    url = f"{BASE_HISTORY_URL}{batch_id}"
    data = http_get_bytes(url, timeout=180, retries=3)
    extracted = extract_zip_csvs(data, wanted)
    missing = [w for w in wanted if w.lower() not in extracted]
    if missing:
        raise RuntimeError(f"前期批次 {batch_id} 缺少必要內政部檔案：{', '.join(missing)}")

    saved: dict[str, Path] = {}
    for fname, content in extracted.items():
        validate_moi_csv_bytes(fname, content)
        p = cache_dir / f"hist_{batch_id}_{fname}"
        p.write_bytes(content)
        saved[fname] = p
    return batch_id, saved, "downloaded"


def fetch_active_files(cache_dir: Path, wanted: tuple[str, ...]) -> dict[str, Path]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    saved: dict[str, Path] = {}
    for fname in wanted:
        url = f"{BASE_ACTIVE_FILE_URL}{fname}"
        content = http_get_bytes(url, timeout=60, retries=3)
        validate_moi_csv_bytes(fname, content)
        p = cache_dir / f"active_{fname}"
        p.write_bytes(content)
        saved[fname] = p
    return saved


def iter_moi_csv_rows(csv_path: Path):
    """Yields (col_map, row) skipping the English second header line."""
    with csv_path.open("r", encoding="utf-8-sig", errors="ignore", newline="") as f:
        reader = csv.reader(f)
        try:
            h1 = next(reader)
        except StopIteration:
            return
        col_map = {name.strip(): idx for idx, name in enumerate(h1)}
        try:
            h2 = next(reader)
        except StopIteration:
            return
        h2_joined = " ".join(h2)
        if "The villages" not in h2_joined and "serial number" not in h2_joined and "transaction sign" not in h2_joined:
            if any(h2):
                yield col_map, h2
        for row in reader:
            if row and any(row):
                yield col_map, row


def col_val(col_map: dict[str, int], row: list[str], *names: str) -> str:
    for name in names:
        idx = col_map.get(name)
        if idx is not None and idx < len(row):
            return row[idx].strip()
    return ""


def parse_sales_sources(
    source_paths: list[tuple[str, Path]],
) -> tuple[list[dict[str, Any]], int, int]:
    """
    解析多個買賣 CSV（按時間順序由舊到新傳入），依官方編號去重（後蓋前以納入官方更正）。
    回傳: (清理後合格交易清單, 原始列數, 去重後總列數)
    """
    raw_total = 0
    dedup_rows: dict[str, tuple[dict[str, int], list[str]]] = {}
    no_serial_idx = 0

    for label, path in source_paths:
        for col_map, row in iter_moi_csv_rows(path):
            raw_total += 1
            serial = col_val(col_map, row, "編號")
            if serial:
                dedup_rows[serial] = (col_map, row)
            else:
                no_serial_idx += 1
                dedup_rows[f"__anon_{label}_{no_serial_idx}"] = (col_map, row)

    clean_records: list[dict[str, Any]] = []
    for _serial, (col_map, row) in dedup_rows.items():
        district = col_val(col_map, row, "鄉鎮市區")
        if district not in TAICHUNG_DISTRICT_SET:
            continue

        target = col_val(col_map, row, "交易標的")
        if target in ("土地", "車位"):
            continue

        note = col_val(col_map, row, "備註")
        if SPECIAL_NOTE_REGEX.search(note):
            continue

        bldg_area = parse_float(col_val(col_map, row, "建物移轉總面積平方公尺"))
        total_price = parse_float(col_val(col_map, row, "總價元"))
        if bldg_area <= 0 or total_price <= 0:
            continue

        tx_ymd = parse_roc_ymd(col_val(col_map, row, "交易年月日"))
        if not tx_ymd:
            continue
        tx_y, tx_m, _tx_d = tx_ymd
        if tx_y < 101:
            continue
        ym = f"{tx_y}/{tx_m:02d}"

        bstate = col_val(col_map, row, "建物型態")
        summary_type: str | None = None
        comp_type: str | None = None
        if "住宅大樓" in bstate:
            summary_type = "大樓"
            comp_type = "電梯大樓"
        elif "華廈" in bstate:
            summary_type = "大樓"
            comp_type = "華廈"
        elif "透天" in bstate:
            summary_type = "透天"
            comp_type = "透天"
        elif "公寓" in bstate:
            summary_type = "公寓"
            comp_type = "公寓"
        elif "套房" in bstate:
            summary_type = "套房"
        else:
            main_use = col_val(col_map, row, "主要用途")
            if "住" in main_use:
                summary_type = "其他住宅"

        # 屋齡計算
        build_ym = parse_roc_ym(col_val(col_map, row, "建築完成年月"))
        age_years: float | None = None
        age_group = "未知"
        if build_ym:
            b_y, b_m = build_ym
            diff = (tx_y - b_y) + (tx_m - b_m) / 12.0
            if diff < 0:
                diff = 0.0
            age_years = round(diff, 1)
            if diff <= 5.0:
                age_group = "5年內"
            elif diff <= 20.0:
                age_group = "6~20年"
            else:
                age_group = "20年以上"

        park_price = parse_float(col_val(col_map, row, "車位總價元"))
        park_area = parse_float(
            col_val(col_map, row, "車位移轉總面積平方公尺", "車位移轉總面積(平方公尺)", "車位面積")
        )
        net_price = total_price - park_price
        net_area = bldg_area - park_area
        net_ping = net_area / PING_FACTOR if net_area > 0 else 0.0

        unit_price_wan: float | None = None
        if net_ping > 0 and net_price > 0:
            up = (net_price / 10000.0) / net_ping
            if 0.5 <= up <= 300.0:
                unit_price_wan = up

        clean_records.append(
            {
                "district": district,
                "ym": ym,
                "summary_type": summary_type,
                "comp_type": comp_type,
                "age_years": age_years,
                "age_group": age_group,
                "net_ping": net_ping,
                "net_price_wan": net_price / 10000.0,
                "unit_price": unit_price_wan,
            }
        )

    return clean_records, raw_total, len(dedup_rows)


def aggregate_summary_buckets(
    records: list[dict[str, Any]],
) -> dict[tuple[str, str, str, str], dict[str, Any]]:
    buckets: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for r in records:
        ym = r["ym"]
        dist = r["district"]
        stype = r["summary_type"]
        age = r["age_group"]
        up = r["unit_price"]

        target_dists = (dist, "全區")
        target_types = ("全部", stype) if stype in ("大樓", "透天", "公寓") else ("全部",)
        target_ages = ("全部", age) if age in ("5年內", "6~20年", "20年以上") else ("全部",)

        for d in target_dists:
            for t in target_types:
                for a in target_ages:
                    key = (ym, d, t, a)
                    b = buckets.get(key)
                    if b is None:
                        b = {"count": 0, "prices": []}
                        buckets[key] = b
                    b["count"] += 1
                    if up is not None:
                        b["prices"].append(up)
    return buckets


def build_summary_outputs(
    fresh_records: list[dict[str, Any]],
    existing_summary_path: Path | None,
    cutoff_ym: str | None,
    latest_season: str,
    full_rebuild: bool,
    total_raw_recent: int,
    now_iso: str,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """
    產生 summary.json 與 summary.csv 列。
    在增量模式（cutoff_ym 非 None 且非 full_rebuild）下：
      - 保留 existing_summary_path 中年月 < cutoff_ym 的歷史月度資料
      - 年月 >= cutoff_ym 完全由本次新下載去重的 fresh_records 重算
    """
    merged_rows: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    cutoff_val = parse_ym_int(cutoff_ym) if (cutoff_ym and not full_rebuild) else -1

    prev_total_raw = 0
    prev_total_clean = 0
    if not full_rebuild and existing_summary_path and existing_summary_path.exists():
        prev = json.loads(existing_summary_path.read_text(encoding="utf-8"))
        prev_total_raw = int(prev.get("total_raw") or 0)
        prev_total_clean = int(prev.get("total_clean") or 0)
        prev_data = prev.get("data", {})
        for d, tmap in prev_data.items():
            for t, amap in tmap.items():
                for a, items in amap.items():
                    for it in items:
                        ym = it.get("m")
                        if not ym:
                            continue
                        if parse_ym_int(ym) < cutoff_val:
                            merged_rows[(ym, d, t, a)] = {
                                "年月": ym,
                                "區": d,
                                "類型": t,
                                "屋齡": a,
                                "成交件數": int(it["c"]),
                                "單價中位數": it.get("med"),
                                "單價平均數": it.get("avg"),
                            }

    fresh_filtered = [
        r for r in fresh_records if (full_rebuild or parse_ym_int(r["ym"]) >= cutoff_val)
    ]
    fresh_buckets = aggregate_summary_buckets(fresh_filtered)
    for (ym, d, t, a), info in fresh_buckets.items():
        prices = info["prices"]
        merged_rows[(ym, d, t, a)] = {
            "年月": ym,
            "區": d,
            "類型": t,
            "屋齡": a,
            "成交件數": info["count"],
            "單價中位數": round(statistics.median(prices), 1) if prices else None,
            "單價平均數": round(statistics.mean(prices), 1) if prices else None,
        }

    def row_sort_key(item: tuple[tuple[str, str, str, str], dict[str, Any]]):
        ym, d, t, a = item[0]
        return (parse_ym_int(ym), d, t, a)

    csv_rows = [v for _, v in sorted(merged_rows.items(), key=row_sort_key)]

    json_tree: dict[str, dict[str, dict[str, list[dict[str, Any]]]]] = {}
    all_yms: list[str] = []
    total_clean_all = 0
    for r in csv_rows:
        d, t, a, ym = r["區"], r["類型"], r["屋齡"], r["年月"]
        json_tree.setdefault(d, {}).setdefault(t, {}).setdefault(a, []).append(
            {
                "m": ym,
                "c": r["成交件數"],
                "med": r["單價中位數"],
                "avg": r["單價平均數"],
            }
        )
        if d == "全區" and t == "全部" and a == "全部":
            all_yms.append(ym)
            total_clean_all += r["成交件數"]

    all_yms_sorted = sorted(set(all_yms), key=parse_ym_int)
    min_ym = all_yms_sorted[0]
    max_ym = all_yms_sorted[-1]

    # 明確偵測尾端因登記時間差尚未完整之月份（例如件數 < 前 6 個月穩定中位數 25% 或 < 200 件）
    all_series = json_tree["全區"]["全部"]["全部"]
    ref_counts = [it["c"] for it in all_series[-9:-3] if it["c"] > 0]
    ref_med = statistics.median(ref_counts) if ref_counts else 500
    partial_threshold = max(200, int(ref_med * 0.25))
    partial_months: list[dict[str, Any]] = []
    for it in reversed(all_series[-3:]):
        if it["c"] < partial_threshold:
            partial_months.append({"m": it["m"], "c": it["c"]})
        else:
            break
    partial_months.reverse()
    partial_set = {p["m"] for p in partial_months}
    latest_complete_month = next(
        (it["m"] for it in reversed(all_series) if it["m"] not in partial_set),
        max_ym,
    )

    min_season = season_from_ym(min_ym).replace("年第", "S").replace("季", "")
    updated_season_label = f"{latest_season[:3]}年第{latest_season[-1]}季"
    payload = {
        "updated_season": updated_season_label,
        "generated_at": now_iso,
        "latest_month": max_ym,
        "latest_complete_month": latest_complete_month,
        "partial_months": partial_months,
        "total_raw": total_raw_recent if full_rebuild else max(prev_total_raw, total_clean_all),
        "total_clean": total_clean_all,
        "season_range": f"{min_season} ~ {latest_season}",
        "districts": ["全區"] + TAICHUNG_DISTRICTS,
        "data": json_tree,
    }
    return payload, csv_rows


def build_comps_12m(
    records: list[dict[str, Any]],
    latest_season: str,
    now_iso: str,
) -> dict[str, Any]:
    """建立近 12 個月可比成交 JSON（相容 price-check 與 districts）。"""
    valid = [
        r
        for r in records
        if r["comp_type"] in ("電梯大樓", "華廈", "透天", "公寓")
        and r["unit_price"] is not None
        and r["net_ping"] >= 0.5
        and r["net_price_wan"] >= 5
    ]
    if not valid:
        raise RuntimeError("comps-12m 無有效成交樣本")

    month_counts: dict[str, int] = {}
    for r in valid:
        month_counts[r["ym"]] = month_counts.get(r["ym"], 0) + 1

    sorted_yms = sorted(month_counts.keys(), key=parse_ym_int)
    # 選擇最近一個有足夠筆數 (>= 50 筆) 的月份作為 window_end，避免剛結算的極少樣本月拉歪視窗
    window_end = sorted_yms[-1]
    for ym in reversed(sorted_yms):
        if month_counts[ym] >= 50:
            window_end = ym
            break

    end_val = parse_ym_int(window_end)
    start_val = end_val - 11
    start_y, start_m = divmod(start_val - 1, 12)
    window_start = f"{start_y}/{start_m + 1:02d}"

    selected = [
        r for r in valid if start_val <= parse_ym_int(r["ym"]) <= end_val
    ]
    selected.sort(
        key=lambda r: (
            parse_ym_int(r["ym"]),
            r["district"],
            r["comp_type"],
            round(r["unit_price"], 1),
        )
    )

    rows = [
        [
            r["district"],
            r["comp_type"],
            r["age_years"],
            round(r["net_ping"], 1),
            round(r["unit_price"], 1),
            int(round(r["net_price_wan"])),
            r["ym"],
        ]
        for r in selected
    ]

    return {
        "source": "內政部不動產成交案件實際資訊",
        "generated_at": now_iso,
        "latest_season": latest_season,
        "window_start": window_start,
        "window_end": window_end,
        "ping_factor": PING_FACTOR,
        "n": len(rows),
        "rows": rows,
    }


def extract_road_name(raw_addr: str, district: str) -> str | None:
    if not raw_addr:
        return None
    s = raw_addr.translate(FULLWIDTH_TRANS).strip()
    s = re.sub(r"^(?:臺中市|台中市)", "", s)
    if district and s.startswith(district):
        s = s[len(district):]
    s = re.sub(r"^[\u4e00-\u9fa5]{1,4}區", "", s)
    s = s.strip()
    if not s:
        return None
    m = ROAD_RE.search(s)
    if m:
        road = m.group(1).strip()
        if len(road) >= 2:
            return road
    m2 = LANE_FALLBACK_RE.search(s)
    if m2:
        road = m2.group(1).strip()
        if len(road) >= 2:
            return road
    return None


def summarize_rent_bucket(items: list[tuple[int, float | None]], include_n_ping: bool) -> dict[str, Any]:
    months = sorted(m for m, _ in items)
    pings = sorted(p for _, p in items if p is not None and p > 0)
    out: dict[str, Any] = {
        "n": len(months),
        "month_p25": int(round(quantile_linear(months, 0.25))),
        "month_p50": int(round(quantile_linear(months, 0.50))),
        "month_p75": int(round(quantile_linear(months, 0.75))),
        "ping_p25": round(quantile_linear(pings, 0.25), 1) if pings else None,
        "ping_p50": round(quantile_linear(pings, 0.50), 1) if pings else None,
        "ping_p75": round(quantile_linear(pings, 0.75), 1) if pings else None,
    }
    if include_n_ping:
        out["n_ping"] = len(pings)
    return out


def build_rent_12m(
    source_paths: list[tuple[str, Path]],
    now_dt: dt.datetime,
) -> dict[str, Any]:
    """建立近 12 個月台中八區租金統計 JSON（相容 rent-lookup 與 rent-check）。"""
    n_raw_concat = 0
    dedup_rows: dict[str, tuple[dict[str, int], list[str]]] = {}
    anon = 0

    for label, path in source_paths:
        for col_map, row in iter_moi_csv_rows(path):
            n_raw_concat += 1
            serial = col_val(col_map, row, "編號")
            if serial:
                dedup_rows[serial] = (col_map, row)
            else:
                anon += 1
                dedup_rows[f"__rent_{label}_{anon}"] = (col_map, row)

    n_dedup = len(dedup_rows)

    parsed_city: list[dict[str, Any]] = []
    for _serial, (col_map, row) in dedup_rows.items():
        district = col_val(col_map, row, "鄉鎮市區")
        if district not in TAICHUNG_DISTRICT_SET:
            continue
        ymd = parse_roc_ymd(col_val(col_map, row, "租賃年月日"))
        if not ymd:
            continue
        c_date = dt.date(ymd[0] + 1911, ymd[1], ymd[2])
        # 排除異常未來日期
        if c_date > now_dt.date():
            continue
        parsed_city.append({"date": c_date, "district": district, "col_map": col_map, "row": row})

    if not parsed_city:
        raise RuntimeError("rent-12m 無有效租賃資料")

    # 找出最新租賃訂約日（排除極端少數異常單日，取倒數第 5 筆以確保代表官方最新批次結算日）
    dates_sorted = sorted(x["date"] for x in parsed_city)
    window_end_date = dates_sorted[-1]
    # 12 個月視窗：去年同日 + 1 天 ~ window_end_date（例如 2025-10-21 ~ 2026-10-20）
    try:
        one_year_ago = window_end_date.replace(year=window_end_date.year - 1)
    except ValueError:
        one_year_ago = window_end_date.replace(year=window_end_date.year - 1, day=28)
    window_start_date = one_year_ago + dt.timedelta(days=1)

    in_window_city = [x for x in parsed_city if window_start_date <= x["date"] <= window_end_date]
    n_window_city_unfiltered = len(in_window_city)

    target_set = set(RENT_TARGETS)
    btype_set = set(RENT_BUILDING_TYPES)

    filtered_records: list[dict[str, Any]] = []
    road_unparsed = 0
    for x in in_window_city:
        district = x["district"]
        if district not in RENT_DISTRICT_SET:
            continue
        col_map, row = x["col_map"], x["row"]
        target = col_val(col_map, row, "交易標的")
        bstate = col_val(col_map, row, "建物型態")
        if target not in target_set or bstate not in btype_set:
            continue

        total_rent = parse_float(col_val(col_map, row, "總額元"))
        park_rent = parse_float(col_val(col_map, row, "車位總額元"))
        net_rent = total_rent - park_rent
        if net_rent <= 0 or net_rent > 500000:
            continue

        bldg_area = parse_float(col_val(col_map, row, "建物總面積平方公尺"))
        park_area = parse_float(col_val(col_map, row, "車位面積平方公尺", "車位面積(平方公尺)"))
        net_area = bldg_area - park_area
        net_ping = net_area / PING_FACTOR if net_area > 0 else 0.0
        ping_rent: float | None = None
        if net_ping > 0:
            pr = net_rent / net_ping
            if 50.0 <= pr <= 20000.0:
                ping_rent = pr

        rental_type = col_val(col_map, row, "出租型態")
        if rental_type not in RENTAL_TYPE_IDS:
            rental_type = ""

        service = col_val(col_map, row, "租賃住宅服務")
        note = col_val(col_map, row, "備註")
        is_social = ("社會住宅" in service) or ("社會住宅" in note)

        addr = col_val(col_map, row, "土地位置建物門牌")
        road = extract_road_name(addr, district)
        if not road:
            road_unparsed += 1

        filtered_records.append(
            {
                "district": district,
                "rental_type": rental_type,
                "is_social": is_social,
                "road": road,
                "month_rent": int(round(net_rent)),
                "ping_rent": ping_rent,
            }
        )

    n_all = len(filtered_records)
    n_social = sum(1 for r in filtered_records if r["is_social"])
    n_ex_social = n_all - n_social

    stats: dict[str, dict[str, Any]] = {}
    for univ_id in ("all", "ex_social"):
        u_recs = (
            filtered_records
            if univ_id == "all"
            else [r for r in filtered_records if not r["is_social"]]
        )
        u_stats: dict[str, Any] = {}

        # 八區合計
        agg_by_type: dict[str, list[tuple[int, float | None]]] = {"all": []}
        for r in u_recs:
            pair = (r["month_rent"], r["ping_rent"])
            agg_by_type["all"].append(pair)
            if r["rental_type"]:
                agg_by_type.setdefault(r["rental_type"], []).append(pair)

        agg_dist_out = {}
        for rt_meta in RENTAL_TYPES_META:
            rt_id = rt_meta["id"]
            if agg_by_type.get(rt_id):
                agg_dist_out[rt_id] = summarize_rent_bucket(
                    agg_by_type[rt_id], include_n_ping=(rt_id == "all")
                )
        u_stats["八區合計"] = {"district": agg_dist_out, "roads": {}}

        # 個別 8 區 + 路段
        for dist in RENT_DISTRICTS:
            d_recs = [r for r in u_recs if r["district"] == dist]
            d_by_type: dict[str, list[tuple[int, float | None]]] = {"all": []}
            road_buckets: dict[str, dict[str, list[tuple[int, float | None]]]] = {}

            for r in d_recs:
                pair = (r["month_rent"], r["ping_rent"])
                d_by_type["all"].append(pair)
                if r["rental_type"]:
                    d_by_type.setdefault(r["rental_type"], []).append(pair)
                if r["road"]:
                    rb = road_buckets.setdefault(r["road"], {"all": []})
                    rb["all"].append(pair)
                    if r["rental_type"]:
                        rb.setdefault(r["rental_type"], []).append(pair)

            d_out = {}
            for rt_meta in RENTAL_TYPES_META:
                rt_id = rt_meta["id"]
                if d_by_type.get(rt_id):
                    d_out[rt_id] = summarize_rent_bucket(
                        d_by_type[rt_id], include_n_ping=(rt_id == "all")
                    )

            roads_out = {}
            for road_name in sorted(road_buckets.keys()):
                rb = road_buckets[road_name]
                r_entry = {}
                for rt_meta in RENTAL_TYPES_META:
                    rt_id = rt_meta["id"]
                    if rb.get(rt_id):
                        r_entry[rt_id] = summarize_rent_bucket(
                            rb[rt_id], include_n_ping=False
                        )
                roads_out[road_name] = r_entry

            u_stats[dist] = {"district": d_out, "roads": roads_out}

        stats[univ_id] = u_stats

    return {
        "source": "內政部不動產成交案件實際資訊（租賃）",
        "source_url": "https://plvr.land.moi.gov.tw/DownloadOpenData",
        "city": "臺中市",
        "city_code": "B",
        "file": "b_lvr_land_c.csv",
        "generated_at": now_dt.isoformat(timespec="seconds"),
        "checked_at": now_dt.date().isoformat(),
        "window_start": window_start_date.isoformat(),
        "window_end": window_end_date.isoformat(),
        "window_note": "已公布訂約日近 12 個月；租賃資料約落後 40 日，不是更新到今天。",
        "ping_factor": PING_FACTOR,
        "districts": RENT_DISTRICTS,
        "rental_types": RENTAL_TYPES_META,
        "universes": [
            {"id": "all", "label": "全部（含社宅）"},
            {"id": "ex_social", "label": "排除社宅"},
        ],
        "thresholds": {"show_price": 10, "flag_small": 5},
        "social_definition": "租賃住宅服務或備註含「社會住宅」（含社會住宅代管、社會住宅包租轉租）。一般代管／轉租／包租不算社宅。",
        "filters": {
            "targets": RENT_TARGETS,
            "building_types": RENT_BUILDING_TYPES,
        },
        "n_universe": {
            "all": n_all,
            "ex_social": n_ex_social,
            "social": n_social,
        },
        "stats": stats,
        "n_raw_concat": n_raw_concat,
        "n_dedup": n_dedup,
        "n_window_city_unfiltered": n_window_city_unfiltered,
        "road_unparsed": road_unparsed,
    }


def validate_outputs(
    summary_payload: dict[str, Any],
    summary_csv_rows: list[dict[str, Any]],
    comps_payload: dict[str, Any],
    rent_payload: dict[str, Any],
    data_dir: Path,
    allow_shrink: bool,
) -> None:
    errors: list[str] = []

    # 1. Summary schema & sanity
    if not summary_payload.get("data", {}).get("全區", {}).get("全部", {}).get("全部"):
        errors.append("summary.json 缺少 全區/全部/全部 資料")
    if len(summary_csv_rows) < 10000:
        errors.append(f"summary.csv 列數過少：{len(summary_csv_rows)}")
    if len(summary_payload.get("districts", [])) < 30:
        errors.append(f"summary.json 行政區數量不足：{len(summary_payload.get('districts', []))}")

    # 2. Comps schema & sanity
    if comps_payload.get("n", 0) < 3000 or comps_payload["n"] != len(comps_payload.get("rows", [])):
        errors.append(f"comps-12m.json 筆數異常：{comps_payload.get('n')}")

    # 3. Rent schema & sanity
    if rent_payload.get("n_universe", {}).get("all", 0) < 3000:
        errors.append(f"rent-12m.json 樣本過少：{rent_payload.get('n_universe')}")
    for u in ("all", "ex_social"):
        if "八區合計" not in rent_payload.get("stats", {}).get(u, {}):
            errors.append(f"rent-12m.json 缺少 stats.{u}.八區合計")

    # 4. Shrink Guard against existing published files
    if not allow_shrink:
        old_summary = data_dir / "summary.json"
        if old_summary.exists():
            prev = json.loads(old_summary.read_text(encoding="utf-8"))
            prev_clean = int(prev.get("total_clean") or 0)
            new_clean = int(summary_payload.get("total_clean") or 0)
            if prev_clean > 0 and new_clean < prev_clean * 0.95:
                errors.append(
                    f"Shrink Guard 觸發：summary total_clean 由 {prev_clean} 降至 {new_clean}（超過 5% 縮減）"
                )

        old_comps = data_dir / "comps-12m.json"
        if old_comps.exists():
            prev = json.loads(old_comps.read_text(encoding="utf-8"))
            prev_n = int(prev.get("n") or 0)
            new_n = int(comps_payload.get("n") or 0)
            if prev_n > 0 and new_n < prev_n * 0.65:
                errors.append(
                    f"Shrink Guard 觸發：comps-12m 筆數由 {prev_n} 降至 {new_n}（超過 35% 縮減）"
                )

        old_rent = data_dir / "rent-12m.json"
        if old_rent.exists():
            prev = json.loads(old_rent.read_text(encoding="utf-8"))
            prev_n = int(prev.get("n_universe", {}).get("all") or 0)
            new_n = int(rent_payload.get("n_universe", {}).get("all") or 0)
            if prev_n > 0 and new_n < prev_n * 0.65:
                errors.append(
                    f"Shrink Guard 觸發：rent-12m 筆數由 {prev_n} 降至 {new_n}（超過 35% 縮減）"
                )

    if errors:
        raise RuntimeError("驗證失敗，中止發布：\n  - " + "\n  - ".join(errors))


def strip_volatile_fields(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {
            k: strip_volatile_fields(v)
            for k, v in obj.items()
            if k not in ("generated_at", "checked_at", "updated_at")
        }
    return obj


def is_semantically_same_json(path: Path, new_payload: dict[str, Any]) -> bool:
    if not path.exists():
        return False
    try:
        old = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return False
    return strip_volatile_fields(old) == strip_volatile_fields(new_payload)


def atomic_write_text(path: Path, content: str, encoding: str = "utf-8") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding=encoding, newline="") as f:
            f.write(content)
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description="全台中實價登錄每週自動更新 ETL")
    parser.add_argument("--data-dir", default=None, help="輸出 data 目錄（預設 repo 根目錄/data）")
    parser.add_argument("--cache-dir", default="/tmp/moi_weekly_cache", help="下載暫存目錄")
    parser.add_argument("--recent-seasons", type=int, default=6, help="增量模式抓取最近幾季（預設 6 季）")
    parser.add_argument("--mutable-seasons", type=int, default=2, help="最近幾季視為可修正季檔（預設 2 季，需依 TTL 重新驗證）")
    parser.add_argument("--mutable-ttl-hours", type=float, default=0.0, help="最近可修正季檔快取 TTL 小時數（預設 0＝每次強制重抓驗證）")
    parser.add_argument("--frozen-ttl-days", type=float, default=30.0, help="較舊已封存季檔快取 TTL 天數（預設 30 天）")
    parser.add_argument("--workers", type=int, default=2, help="並行下載數（預設 2，避免內政部限速）")
    parser.add_argument("--full", action="store_true", help="完整從 101S1 重抓所有歷史季別")
    parser.add_argument("--allow-shrink", action="store_true", help="允許筆數大幅縮減（僅限人工查證後使用）")
    parser.add_argument("--skip-if-unchanged", action="store_true", help="若資料內容未變動則略過寫入（CI 冪等用）")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    data_dir = Path(args.data_dir) if args.data_dir else (repo_root / "data")
    cache_dir = Path(args.cache_dir)
    now_dt = dt.datetime.now(TAIPEI_TZ)
    now_iso = now_dt.isoformat(timespec="seconds")

    print("=== 全台中實價登錄每週動態資料庫更新 ===")
    print(f"執行時間：{now_iso}")
    print(f"輸出目錄：{data_dir}")

    all_seasons = discover_seasons()
    print(f"內政部可下載季別共 {len(all_seasons)} 季：{all_seasons[0]} ~ {all_seasons[-1]}")

    existing_summary_path = data_dir / "summary.json"
    full_rebuild = args.full or not existing_summary_path.exists()
    target_seasons = all_seasons if full_rebuild else all_seasons[-args.recent_seasons:]
    rent_seasons_set = set(all_seasons[-6:])

    print(f"模式：{'完整重算' if full_rebuild else f'增量更新（最近 {len(target_seasons)} 季：{target_seasons[0]} ~ {target_seasons[-1]}）'}")

    # 下載季檔（所有指定季檔與必要 a/c 檔缺任一即立即失敗；最近可修正季檔不可永久命中快取）
    mutable_seasons_set = set(target_seasons[-max(1, args.mutable_seasons):])
    mutable_ttl_sec = max(0.0, args.mutable_ttl_hours) * 3600.0
    frozen_ttl_sec = max(0.0, args.frozen_ttl_days) * 86400.0

    season_results: dict[str, dict[str, Path]] = {}
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futs = {}
        for s in target_seasons:
            wanted = ("b_lvr_land_a.csv", "b_lvr_land_c.csv") if s in rent_seasons_set else ("b_lvr_land_a.csv",)
            ttl_sec = mutable_ttl_sec if s in mutable_seasons_set else frozen_ttl_sec
            futs[pool.submit(fetch_season_files, s, cache_dir, wanted, ttl_sec)] = (s, wanted)
        for fut in as_completed(futs):
            s_req, wanted_req = futs[fut]
            s, files, status = fut.result()  # 任何下載或缺少檔案例外直接中止
            for w in wanted_req:
                if w not in files:
                    raise RuntimeError(f"季檔 {s} 缺少必要檔案 {w}，中止產出候選")
            season_results[s] = files
            tier = "mutable" if s in mutable_seasons_set else "frozen"
            print(f"  [季檔 {s} ({tier})] {status} ({', '.join(files.keys())})", flush=True)

    valid_seasons = sorted(season_results.keys(), key=season_sort_key)
    if len(valid_seasons) != len(target_seasons):
        raise RuntimeError(f"指定季檔未完整取得：{len(valid_seasons)} / {len(target_seasons)}")
    latest_season = valid_seasons[-1]

    # 下載近期前期批次（若有，任一失敗立即中止）與當期必要 a/c 檔（缺任一即中止）
    history_batches = discover_history_batches()
    history_results: dict[str, dict[str, Path]] = {}
    for b in history_batches:
        bid, files, status = fetch_history_batch_files(b, cache_dir, ("b_lvr_land_a.csv", "b_lvr_land_c.csv"))
        history_results[bid] = files
        print(f"  [前期 {bid}] {status} ({', '.join(files.keys())})", flush=True)

    active_wanted = ("b_lvr_land_a.csv", "b_lvr_land_c.csv")
    active_files = fetch_active_files(cache_dir, active_wanted)
    for w in active_wanted:
        if w not in active_files:
            raise RuntimeError(f"當期必要檔案 {w} 缺漏，中止產出候選")
    print(f"  [當期批次] 取得並驗收：{', '.join(active_files.keys())}", flush=True)

    # 按時間順序整理買賣與租賃來源（舊 -> 新，以便去重時以最新版為準）
    sales_sources: list[tuple[str, Path]] = []
    rent_sources: list[tuple[str, Path]] = []
    for s in valid_seasons:
        if "b_lvr_land_a.csv" in season_results[s]:
            sales_sources.append((s, season_results[s]["b_lvr_land_a.csv"]))
        if s in rent_seasons_set and "b_lvr_land_c.csv" in season_results[s]:
            rent_sources.append((s, season_results[s]["b_lvr_land_c.csv"]))
    for bid in sorted(history_results.keys()):
        if "b_lvr_land_a.csv" in history_results[bid]:
            sales_sources.append((f"hist_{bid}", history_results[bid]["b_lvr_land_a.csv"]))
        if "b_lvr_land_c.csv" in history_results[bid]:
            rent_sources.append((f"hist_{bid}", history_results[bid]["b_lvr_land_c.csv"]))
    if "b_lvr_land_a.csv" in active_files:
        sales_sources.append(("active", active_files["b_lvr_land_a.csv"]))
    if "b_lvr_land_c.csv" in active_files:
        rent_sources.append(("active", active_files["b_lvr_land_c.csv"]))

    # 計算增量切點：取所抓季別中第 2 季的起始月（例如抓 114S3~115S4 -> 第 2 季 114S4 起始為 114/09，
    # 確保 >= cutoff_ym 的所有交易簽約月皆已完整收錄於本視窗，不會漏掉前季尾段延遲登記）
    cutoff_ym: str | None = None
    if not full_rebuild:
        anchor_s = valid_seasons[1] if len(valid_seasons) >= 2 else valid_seasons[0]
        ay, aq = int(anchor_s[:3]), int(anchor_s[-1])
        # 各季登記起始月：S1->前1年12月, S2->3月, S3->6月, S4->9月；保守取該季第1個完整月
        start_month_map = {1: 1, 2: 4, 3: 7, 4: 10}
        cutoff_ym = f"{ay}/{start_month_map[aq]:02d}"
        print(f"增量合併切點：保留 < {cutoff_ym} 歷史月度，重算 >= {cutoff_ym}", flush=True)

    # 1. 解析買賣資料
    sales_records, sales_raw_cnt, sales_dedup_cnt = parse_sales_sources(sales_sources)
    print(f"買賣解析完成：原始 {sales_raw_cnt:,} 列 → 去重 {sales_dedup_cnt:,} 列 → 清理後住宅 {len(sales_records):,} 筆")

    summary_payload, summary_csv_rows = build_summary_outputs(
        fresh_records=sales_records,
        existing_summary_path=existing_summary_path,
        cutoff_ym=cutoff_ym,
        latest_season=latest_season,
        full_rebuild=full_rebuild,
        total_raw_recent=sales_raw_cnt,
        now_iso=now_iso,
    )
    comps_payload = build_comps_12m(sales_records, latest_season=latest_season, now_iso=now_iso)

    # 2. 解析租賃資料
    rent_payload = build_rent_12m(rent_sources, now_dt=now_dt)
    print(
        f"租賃解析完成：原始 {rent_payload['n_raw_concat']:,} 列 → 去重 {rent_payload['n_dedup']:,} 列"
        f" → 八區近12月 {rent_payload['n_universe']['all']:,} 筆（排除社宅 {rent_payload['n_universe']['ex_social']:,} 筆）"
    )

    # 3. 驗證與防縮水閘門
    validate_outputs(
        summary_payload=summary_payload,
        summary_csv_rows=summary_csv_rows,
        comps_payload=comps_payload,
        rent_payload=rent_payload,
        data_dir=data_dir,
        allow_shrink=args.allow_shrink,
    )
    print("✅ 資料驗證與防縮水閘門全數通過！")

    # 4. 冪等檢查（CI 用）
    same_summary = is_semantically_same_json(data_dir / "summary.json", summary_payload)
    same_comps = is_semantically_same_json(data_dir / "comps-12m.json", comps_payload)
    same_rent = is_semantically_same_json(data_dir / "rent-12m.json", rent_payload)

    if args.skip_if_unchanged and same_summary and same_comps and same_rent:
        print("ℹ️ 實價買賣、可比成交與租賃資料皆無變動，略過寫檔（保持冪等）。")
        return 0

    # 5. 原子寫入所有正式輸出檔
    if not (args.skip_if_unchanged and same_summary):
        summary_json_str = json.dumps(summary_payload, ensure_ascii=False, separators=(",", ":"))
        atomic_write_text(data_dir / "summary.json", summary_json_str)
        atomic_write_text(
            data_dir / "summary.js",
            "window.TAICHUNG_SUMMARY_DATA = " + summary_json_str + ";\n",
        )
        csv_buf = io.StringIO()
        csv_fields = ["年月", "區", "類型", "屋齡", "成交件數", "單價中位數", "單價平均數"]
        writer = csv.DictWriter(csv_buf, fieldnames=csv_fields)
        writer.writeheader()
        writer.writerows(summary_csv_rows)
        atomic_write_text(data_dir / "summary.csv", csv_buf.getvalue(), encoding="utf-8-sig")
        print(f"已更新 summary.json / summary.js / summary.csv（最新月份：{summary_payload['latest_month']}，共 {len(summary_csv_rows):,} 列）")

    if not (args.skip_if_unchanged and same_comps):
        atomic_write_text(
            data_dir / "comps-12m.json",
            json.dumps(comps_payload, ensure_ascii=False, separators=(",", ":")),
        )
        print(
            f"已更新 comps-12m.json（期間：{comps_payload['window_start']} ~ {comps_payload['window_end']}，共 {comps_payload['n']:,} 筆）"
        )

    if not (args.skip_if_unchanged and same_rent):
        atomic_write_text(
            data_dir / "rent-12m.json",
            json.dumps(rent_payload, ensure_ascii=False, separators=(",", ":")),
        )
        print(
            f"已更新 rent-12m.json（期間：{rent_payload['window_start']} ~ {rent_payload['window_end']}，共 {rent_payload['n_universe']['all']:,} 筆）"
        )

    meta_payload = {
        "updated_at": now_iso,
        "latest_season": latest_season,
        "summary_latest_month": summary_payload["latest_month"],
        "summary_latest_complete_month": summary_payload.get("latest_complete_month"),
        "summary_partial_months": summary_payload.get("partial_months", []),
        "summary_rows": len(summary_csv_rows),
        "summary_total_clean": summary_payload["total_clean"],
        "comps_window": [comps_payload["window_start"], comps_payload["window_end"]],
        "comps_n": comps_payload["n"],
        "rent_window": [rent_payload["window_start"], rent_payload["window_end"]],
        "rent_n_all": rent_payload["n_universe"]["all"],
        "rent_n_ex_social": rent_payload["n_universe"]["ex_social"],
        "source_seasons_fetched": valid_seasons,
        "active_batches_fetched": sorted(active_files.keys()),
    }
    atomic_write_text(
        data_dir / "refresh-meta.json",
        json.dumps(meta_payload, ensure_ascii=False, indent=2) + "\n",
    )
    print(f"已更新 refresh-meta.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
