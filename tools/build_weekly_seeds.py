#!/usr/bin/env python3
"""
tools/build_weekly_seeds.py

依 ecard-v1 chunked base64 + SHA-256 規格，從已驗證的本機公開彙總資料
（data/summary.json、data/comps-12m.json、data/rent-12m.json）產出
Google Sheet 週更分頁 seed CSV、正規化 JSON 與候選檔清單 manifest.json。

本腳本「不重新下載內政部資料」、「不寫入任何 Google Sheet 或遠端服務」，
只做本機公開去識別彙總打包與嚴格驗證。
"""

from __future__ import annotations

import argparse
import base64
import csv
import datetime as dt
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

WORKBOOK_ID = "1Rz3FfQ2l2C0G9LT-VaM-WVZ2TjgTaiMnR8ehdhOQD-M"
CHUNK_SIZE = 20000
MAX_CHUNKS = 2000
MAX_BYTES = 15_000_000
TAIPEI_TZ = dt.timezone(dt.timedelta(hours=8))

TAICHUNG_29 = {
    "中區", "東區", "南區", "西區", "北區", "西屯區", "南屯區", "北屯區",
    "豐原區", "東勢區", "大甲區", "清水區", "沙鹿區", "梧棲區", "后里區",
    "神岡區", "潭子區", "大雅區", "新社區", "石岡區", "外埔區", "大安區",
    "烏日區", "大肚區", "龍井區", "霧峰區", "太平區", "大里區", "和平區",
}
COMP_TYPES = {"電梯大樓", "華廈", "透天", "公寓"}


def roc_ym_to_iso_month_start(ym: str) -> str:
    y_str, m_str = ym.split("/")
    return f"{int(y_str) + 1911:04d}-{int(m_str):02d}-01"


def validate_public_only(name: str, data: dict[str, Any]) -> tuple[str, int, str]:
    """驗證公開去識別彙總口徑，回傳 (manifest_date, total_records, coverage_str)。"""
    if name == "summary":
        all_rows = data["data"]["全區"]["全部"]["全部"]
        total_clean = int(data["total_clean"])
        sum_all = sum(int(r["c"]) for r in all_rows)
        if total_clean != sum_all or total_clean < 10000:
            raise ValueError(f"summary total_clean mismatch: {total_clean} vs {sum_all}")
        latest_m = data["latest_month"]
        if all_rows[-1]["m"] != latest_m:
            raise ValueError(f"summary latest_month mismatch: {latest_m} vs {all_rows[-1]['m']}")
        if len(data["districts"]) != 30 or data["districts"][0] != "全區":
            raise ValueError("summary districts invalid")
        return roc_ym_to_iso_month_start(latest_m), total_clean, f"{all_rows[0]['m']} ~ {latest_m} ({data['updated_season']})"

    if name == "comps":
        rows = data["rows"]
        n = int(data["n"])
        if n != len(rows) or n < 1000:
            raise ValueError(f"comps count invalid: n={n}, len={len(rows)}")
        for r in rows:
            if not isinstance(r, list) or len(r) != 7:
                raise ValueError("comps row must have exactly 7 public de-identified columns")
            if r[0] not in TAICHUNG_29 or r[1] not in COMP_TYPES:
                raise ValueError(f"comps invalid district/type: {r[0]}/{r[1]}")
        return roc_ym_to_iso_month_start(data["window_end"]), n, f"{data['window_start']} ~ {data['window_end']}"

    if name == "rent":
        nu = data["n_universe"]
        n_all = int(nu["all"])
        n_ex = int(nu["ex_social"])
        n_soc = int(nu["social"])
        if n_all < 1000 or n_ex + n_soc != n_all:
            raise ValueError(f"rent universe mismatch: {nu}")
        if data["stats"]["all"]["八區合計"]["district"]["all"]["n"] != n_all:
            raise ValueError("rent stats.all total mismatch")
        if data["stats"]["ex_social"]["八區合計"]["district"]["all"]["n"] != n_ex:
            raise ValueError("rent stats.ex_social total mismatch")
        return data["window_end"], n_all, f"{data['window_start']} ~ {data['window_end']}"

    raise ValueError(f"unknown dataset: {name}")


def build_seed(name: str, src_path: Path, out_dir: Path) -> dict[str, Any]:
    data = json.loads(src_path.read_text(encoding="utf-8"))
    manifest_date, total_records, coverage = validate_public_only(name, data)

    raw_bytes = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(raw_bytes) > MAX_BYTES:
        raise ValueError(f"{name} exceeds MAX_BYTES ({len(raw_bytes)} > {MAX_BYTES})")

    sha256_hex = hashlib.sha256(raw_bytes).hexdigest()
    enc = base64.b64encode(raw_bytes).decode("ascii")
    parts = [enc[i : i + CHUNK_SIZE] for i in range(0, len(enc), CHUNK_SIZE)]
    if not parts or len(parts) > MAX_CHUNKS:
        raise ValueError(f"{name} chunk count out of bounds: {len(parts)}")

    header = f"ecard-v1:{name}:{manifest_date}:{sha256_hex}:{len(parts)}:{len(raw_bytes)}:{total_records}"

    out_dir.mkdir(parents=True, exist_ok=True)
    seed_json_path = out_dir / f"{name}.json"
    seed_csv_path = out_dir / f"週更_{name}.csv"

    seed_json_path.write_bytes(raw_bytes)
    with seed_csv_path.open("w", encoding="ascii", newline="") as f:
        w = csv.writer(f)
        w.writerow([header])
        for i, chunk in enumerate(parts, start=1):
            w.writerow([f"{i:04d}:{chunk}"])

    return {
        "dataset": name,
        "tab_name": f"週更_{name}",
        "source_file": str(src_path),
        "seed_csv": f"staged/週更_{name}.csv",
        "seed_json": f"staged/{name}.json",
        "manifest_header": header,
        "manifest_date": manifest_date,
        "coverage": coverage,
        "latest_complete_month": data.get("latest_complete_month"),
        "partial_months": data.get("partial_months"),
        "generated_at": data.get("generated_at"),
        "checked_at": data.get("checked_at"),
        "total_records": total_records,
        "byte_length": len(raw_bytes),
        "chunk_count": len(parts),
        "sha256": sha256_hex,
        "csv_bytes": seed_csv_path.stat().st_size,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="產出 taichung-house 週更 ecard-v1 seed CSV/JSON 與候選清單")
    parser.add_argument("--data-dir", default=None, help="來源 data 目錄（預設 repo/data）")
    parser.add_argument("--out-dir", default=None, help="輸出 staged 目錄（預設 repo/staged）")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    data_dir = Path(args.data_dir) if args.data_dir else (repo_root / "data")
    out_dir = Path(args.out_dir) if args.out_dir else (repo_root / "staged")

    specs = [
        ("summary", data_dir / "summary.json"),
        ("comps", data_dir / "comps-12m.json"),
        ("rent", data_dir / "rent-12m.json"),
    ]

    entries = []
    for name, src in specs:
        if not src.exists():
            raise FileNotFoundError(f"找不到來源檔：{src}")
        info = build_seed(name, src, out_dir)
        entries.append(info)
        print(
            f"[OK] 週更_{name}.csv | date={info['manifest_date']} | chunks={info['chunk_count']} "
            f"| bytes={info['byte_length']:,} | total={info['total_records']:,} | sha256={info['sha256'][:12]}..."
        )

    # 若已整合 housepop 候選 seed，一併驗證並列入 manifest
    housepop_csv = out_dir / "週更_housepop.csv"
    housepop_json = out_dir / "housepop.json"
    if housepop_csv.exists() and housepop_json.exists():
        raw_hp = housepop_json.read_bytes()
        hp_data = json.loads(raw_hp.decode("utf-8"))
        with housepop_csv.open("r", encoding="ascii", newline="") as f:
            hp_rows = [r[0] for r in csv.reader(f) if r]
        hp_hdr = hp_rows[0]
        hparts = hp_hdr.split(":")
        hp_sha = hashlib.sha256(raw_hp).hexdigest()
        if len(hparts) != 7 or hparts[0] != "ecard-v1" or hparts[1] != "housepop" or hparts[3] != hp_sha or int(hparts[4]) != len(hp_rows) - 1 or int(hparts[5]) != len(raw_hp):
            raise ValueError("週更_housepop.csv 驗證失敗")
        entries.append({
            "dataset": "housepop",
            "tab_name": "週更_housepop",
            "source_file": "staged/housepop.json",
            "seed_csv": "staged/週更_housepop.csv",
            "seed_json": "staged/housepop.json",
            "manifest_header": hp_hdr,
            "manifest_date": hparts[2],
            "coverage": f"107/12 ~ {hp_data['latest_period']}",
            "latest_complete_month": hp_data["latest_period"],
            "partial_months": None,
            "generated_at": None,
            "checked_at": None,
            "total_records": int(hparts[6]),
            "byte_length": len(raw_hp),
            "chunk_count": int(hparts[4]),
            "sha256": hp_sha,
            "csv_bytes": housepop_csv.stat().st_size,
        })
        print(
            f"[OK] 週更_housepop.csv | date={hparts[2]} | chunks={hparts[4]} "
            f"| bytes={len(raw_hp):,} | total={int(hparts[6]):,} | sha256={hp_sha[:12]}..."
        )

    manifest = {
        "schema": "ecard-v1",
        "status": "local-candidate-only",
        "workbook_id": WORKBOOK_ID,
        "built_at": dt.datetime.now(TAIPEI_TZ).isoformat(timespec="seconds"),
        "datasets": entries,
        "candidate_files": [
            ".github/workflows/weekly-moi-refresh.yml",
            "assets/weekly-data.js",
            "tools/weekly_moi_refresh.py",
            "tools/build_weekly_seeds.py",
            "index.html",
            "price-check/index.html",
            "districts/index.html",
            "rent-lookup/index.html",
            "rent-check/index.html",
            "population/index.html",
            "population/data/weekly.js",
            "data/summary.json",
            "data/summary.js",
            "data/summary.csv",
            "data/comps-12m.json",
            "data/rent-12m.json",
            "data/refresh-meta.json",
            "staged/週更_summary.csv",
            "staged/summary.json",
            "staged/週更_comps.csv",
            "staged/comps.json",
            "staged/週更_rent.csv",
            "staged/rent.json",
            "staged/週更_housepop.csv",
            "staged/housepop.json",
            "staged/manifest.json",
            "staged/README.md",
        ],
    }

    (out_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(f"[OK] 已寫入候選清單：{out_dir / 'manifest.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
