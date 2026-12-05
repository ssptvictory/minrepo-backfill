"""
みんパチ(https://minpachi.com/)の店ページから、遊技料金(貸玉・貸メダルの料金)・
交換率・1日の再プレイ上限を取る(2026-12-05)。

- 対象: data/entry_rules.parquet の店(みんレポで集めている店)。
  data/priority_halls.json の店 → まだ一度も調べていない店 → 調べてから日が経った店 の順。
- 1店につき 検索1回 + 店ページ1回。前に見つけた店はURLを覚えておき、検索を省く。
- アクセスの間は MIN_INTERVAL 秒以上。1回の実行で MAX_HALLS 店まで。
- 断られたとき(403・429・5xx)や通信の失敗が続いたときは、その回はすぐ終わる(取り直さない)。
- 取り直しの間隔: 取れた店は REFRESH_DAYS 日、見つからなかった店は RETRY_DAYS 日。
- 店名が一致しても住所が合わない場合は status=address_mismatch として残す(使う側で除く)。
- robots.txt: /wp-admin/ 以外はすべて許可(2026-12-05 確認)。利用規約のページは無い。
  サイトの内部向けの /api/ は使わない。

結果: data/minpachi_exchange_rates.parquet(1店1行。料金・交換率・再プレイ上限は
{遊技の種類: 文字} の JSON 文字列で、文字はページのまま残す)。
"""
import json
import os
import re
import sys
import time
import unicodedata
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from bs4 import BeautifulSoup

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
from match_interviews import normalize  # noqa: E402

ENTRY_RULES_PATH = SCRIPT_DIR / "data" / "entry_rules.parquet"
PRIORITY_PATH = SCRIPT_DIR / "data" / "priority_halls.json"
MINPACHI_RULES_PATH = SCRIPT_DIR / "data" / "minpachi_hall_rules.parquet"
OUT_PATH = SCRIPT_DIR / "data" / "minpachi_exchange_rates.parquet"

MAX_HALLS = int(os.environ.get("MINPACHI_MAX_HALLS", "60"))
MIN_INTERVAL = float(os.environ.get("MINPACHI_MIN_INTERVAL", "3"))
TIME_BUDGET_SECONDS = int(os.environ.get("MINPACHI_TIME_BUDGET", "900"))
REFRESH_DAYS = 90
RETRY_DAYS = 30
MAX_CONSECUTIVE_ERRORS = 3

BASE = "https://minpachi.com/"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    )
}
NAV_SLUGS = {
    "hajimetenokata", "ranking", "userinfo", "besthallranking", "worsthallranking",
    "search", "category", "feed", "wp-login", "privacy", "api", "link", "new-comments",
}
COLUMNS = [
    "hall_name", "status", "minpachi_url", "minpachi_name", "minpachi_address",
    "address_match", "lend_prices", "exchange_rates", "replay_limits", "last_checked_date",
]


class Refused(Exception):
    """相手に断られた(この回はここで終わる)。"""


class Fetcher:
    """アクセスを1か所に集め、間隔と断られたときの終わり方をそろえる。"""

    def __init__(self, session=None, clock=time.monotonic, sleep=time.sleep):
        self.session = session or requests.Session()
        self.clock, self.sleep = clock, sleep
        self.last = None
        self.count = 0
        self.consecutive_errors = 0

    def get(self, url):
        if self.last is not None:
            wait = MIN_INTERVAL - (self.clock() - self.last)
            if wait > 0:
                self.sleep(wait)
        self.last = self.clock()
        self.count += 1
        try:
            resp = self.session.get(url, headers=HEADERS, timeout=20)
        except requests.exceptions.RequestException as e:
            self.consecutive_errors += 1
            if self.consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                raise Refused(f"通信の失敗が{self.consecutive_errors}回続いた: {e}")
            return None
        if resp.status_code in (403, 429) or resp.status_code >= 500:
            raise Refused(f"HTTP {resp.status_code} {url}")
        if resp.status_code != 200:
            self.consecutive_errors = 0
            return None
        self.consecutive_errors = 0
        resp.encoding = "utf-8"
        return resp.text


# ---------- ページの読み取り ----------

def parse_search(html):
    """検索結果から (店名, URL) を順に返す。"""
    soup = BeautifulSoup(html, "html.parser")
    results, seen = [], set()
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if "?" in href or "#" in href or not href.startswith(BASE):
            continue
        parts = href[len(BASE):].strip("/").split("/")
        if len(parts) != 1 or not parts[0] or parts[0] in NAV_SLUGS or "%" in parts[0]:
            continue
        text = a.get_text(strip=True)
        if text and href not in seen:
            seen.add(href)
            results.append((text, href))
    return results


SECTIONS = {
    "遊技料金": "lend_prices",
    "交換率(換金率)": "exchange_rates",
    "交換率（換金率）": "exchange_rates",
}


def parse_hall_page(html):
    """店ページの表から 店名・住所・料金・交換率・再プレイ上限 を取る。"""
    soup = BeautifulSoup(html, "html.parser")
    out = {"name": "", "address": "", "lend_prices": {}, "exchange_rates": {}, "replay_limits": {}}
    h1 = soup.find("h1")
    if h1:
        out["name"] = h1.get_text(" ", strip=True)
    section = None
    for tr in soup.find_all("tr"):
        th, td = tr.find("th"), tr.find("td")
        if not th:
            continue
        label = th.get_text(" ", strip=True)
        value = td.get_text(" ", strip=True) if td else ""
        if label == "住所" and not out["address"]:
            out["address"] = value
            continue
        if not value:  # 見出しの行
            if label in SECTIONS:
                section = SECTIONS[label]
            elif label.startswith("1日の再プレイ上限"):
                section = "replay_limits"
            else:
                section = None
            continue
        if section:
            out[section][label] = value
    return out


_KANJI = {"〇": 0, "一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}


def _kanji_to_int(k):
    """一〜九十九の漢数字を数に(十・二十三 など)。"""
    if "十" in k:
        a, _, b = k.partition("十")
        return (_KANJI[a] if a else 1) * 10 + (_KANJI[b] if b else 0)
    n = 0
    for ch in k:
        n = n * 10 + _KANJI[ch]
    return n


def norm_address(s):
    s = unicodedata.normalize("NFKC", str(s or ""))
    s = re.sub(r"([〇一二三四五六七八九十]+)(?=丁目|番|号)", lambda m: str(_kanji_to_int(m.group(1))), s)
    s = s.replace("番地の", "-")
    s = re.sub(r"〒?\s*\d{3}-?\d{4}", "", s)
    s = s.replace("地図へ", "")
    s = re.sub(r"[‐-‒–—―ー−－]", "-", s)
    s = re.sub(r"(\d+)丁目", r"\1-", s)
    s = re.sub(r"(\d+)番地?", r"\1-", s)
    s = re.sub(r"(\d+)号", r"\1", s)
    s = re.sub(r"\s+", "", s)
    s = re.sub(r"^(東京都|北海道|(?:京都|大阪)府|.{2,3}県)", "", s)
    return s


def _address_key(n):
    """市区町村・町名と、番地の最初の2つの数字まで(例: 豊島区南池袋1-21)。"""
    m = re.match(r"^\D*\d+(?:-\d+)?", n)
    return m.group(0) if m else n[:10]


def address_matches(a, b):
    """市区町村〜番地の先頭がそろっていれば同じ店とみる(建物名・階の違いは無視)。どちらかが空なら None。"""
    na, nb = norm_address(a), norm_address(b)
    if not na or not nb:
        return None
    return nb.startswith(_address_key(na)) or na.startswith(_address_key(nb))


# ---------- 対象の選び方 ----------

def load_existing():
    if OUT_PATH.exists():
        return pq.read_table(OUT_PATH).to_pandas()
    return pd.DataFrame(columns=COLUMNS)


def choose_targets(entry, priority, existing, today):
    last = {r.hall_name: r for r in existing.itertuples()}
    due = []
    for name in entry["hall_name"]:
        r = last.get(name)
        if r is None:
            due.append((0 if name in priority else 1, date.min, name))
            continue
        checked = pd.to_datetime(r.last_checked_date).date()
        wait = REFRESH_DAYS if r.status == "ok" else RETRY_DAYS
        if checked + timedelta(days=wait) <= today:
            due.append((0 if name in priority else 2, checked, name))
    due.sort()
    return [name for _, _, name in due]


def known_urls(existing):
    urls = {}
    if MINPACHI_RULES_PATH.exists():
        for r in pd.read_parquet(MINPACHI_RULES_PATH).itertuples():
            if r.url:
                urls[r.hall_name] = r.url
    for r in existing.itertuples():
        if r.status in ("ok", "no_rate_section") and r.minpachi_url:
            urls[r.hall_name] = r.minpachi_url
    return urls


# ---------- 1店ぶん ----------

def check_hall(f, name, address, url_hint):
    row = {c: None for c in COLUMNS}
    row.update(hall_name=name, lend_prices="{}", exchange_rates="{}", replay_limits="{}")
    candidates = []
    if url_hint:
        candidates.append(url_hint)
    else:
        html = f.get(f"{BASE}?s={quote(name)}")
        if html is None:
            row["status"] = "error"
            return row
        target = normalize(name)
        for text, href in parse_search(html):
            cand = normalize(text)
            if target and cand and (target in cand or cand in target):
                candidates.append(href)
        candidates = candidates[:2]
    if not candidates:
        row["status"] = "not_found"
        return row

    for href in candidates:
        html = f.get(href)
        if html is None:
            row["status"] = "error"
            continue
        info = parse_hall_page(html)
        match = address_matches(address, info["address"])
        row.update(
            minpachi_url=href, minpachi_name=info["name"], minpachi_address=info["address"],
            address_match=match,
            lend_prices=json.dumps(info["lend_prices"], ensure_ascii=False),
            exchange_rates=json.dumps(info["exchange_rates"], ensure_ascii=False),
            replay_limits=json.dumps(info["replay_limits"], ensure_ascii=False),
        )
        if match is False:
            row["status"] = "address_mismatch"
            continue  # 2つ目の候補があれば見る
        row["status"] = "ok" if info["exchange_rates"] else "no_rate_section"
        return row
    return row


def recheck_addresses(existing, entry):
    """前に取った住所を、今の照合で見直す(アクセスはしない)。照合の直しを過去の分にも効かせる。"""
    if not len(existing):
        return existing
    addr = dict(zip(entry["hall_name"], entry["address"]))
    existing = existing.copy()
    for i, r in existing.iterrows():
        if r["status"] not in ("ok", "address_mismatch") or not r["minpachi_address"]:
            continue
        match = address_matches(addr.get(r["hall_name"]), r["minpachi_address"])
        existing.at[i, "address_match"] = match
        if match is False:
            existing.at[i, "status"] = "address_mismatch"
        elif r["status"] == "address_mismatch":
            existing.at[i, "status"] = "ok" if json.loads(r["exchange_rates"] or "{}") else "no_rate_section"
    return existing


def save(existing, rows):
    new = pd.DataFrame(rows, columns=COLUMNS)
    combined = pd.concat([existing[COLUMNS], new], ignore_index=True) if len(existing) else new
    combined = combined.drop_duplicates(subset=["hall_name"], keep="last")
    combined["address_match"] = combined["address_match"].astype("object")
    combined["last_checked_date"] = combined["last_checked_date"].astype(str)
    pq.write_table(pa.Table.from_pandas(combined, preserve_index=False), OUT_PATH,
                   compression="zstd", compression_level=15)
    return combined


def run(fetcher=None, today=None):
    start = time.monotonic()
    today = today or date.today()
    f = fetcher or Fetcher()
    entry = pd.read_parquet(ENTRY_RULES_PATH)
    priority = set(json.loads(PRIORITY_PATH.read_text())["halls"]) if PRIORITY_PATH.exists() else set()
    existing = recheck_addresses(load_existing(), entry)
    targets = choose_targets(entry, priority, existing, today)[:MAX_HALLS]
    urls = known_urls(existing)
    addr = dict(zip(entry["hall_name"], entry["address"]))
    print(f"対象 {len(targets)}店(上限 {MAX_HALLS})")

    rows = []
    try:
        for i, name in enumerate(targets):
            if time.monotonic() - start > TIME_BUDGET_SECONDS:
                print("時間切れ")
                break
            row = check_hall(f, name, addr.get(name), urls.get(name))
            row["last_checked_date"] = today.isoformat()
            rows.append(row)
            print(f"[{i+1}/{len(targets)}] {name}: {row['status']} {row['exchange_rates']}")
    except Refused as e:
        print(f"断られたので終わる: {e}")
    print(f"アクセス {f.count}回")
    if rows or len(existing):
        combined = save(existing, rows)
        print(f"保存: {OUT_PATH.name}({len(combined)}行、今回 {len(rows)}店)")
    return rows


if __name__ == "__main__":
    run()
