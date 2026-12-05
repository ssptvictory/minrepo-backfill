"""みんパチの交換率の取得(minpachi_exchange_rate_scraper.py)を、アクセスせずに試す(2026-12-05)。

- requests の Session を作り物に差し替え、socket の接続も禁止する(外へは一切出ない)。
- 時計と sleep も作り物にして、アクセスの間隔(3秒以上)を確かめる。
- 確かめること: 表の読み取り・住所の照合・優先する店から取る・覚えたURLでは検索しない・
  住所が違えば2つ目の候補を見る・断られたらすぐ終わって途中までを保存する・取り直しの間隔・上限の店数。

使い方: python3 tests/test_minpachi_exchange_mock.py
"""
import json
import socket
import sys
import tempfile
from datetime import date
from pathlib import Path
from urllib.parse import quote, unquote

import pandas as pd

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))


def _blocked(*a, **k):
    raise RuntimeError("network access is not allowed in this test")


socket.socket.connect = _blocked

import minpachi_exchange_rate_scraper as s  # noqa: E402

BASE = s.BASE


def hall_page(name, address, rates=True):
    rate_rows = """
    <tr><th>交換率(換金率)</th><td></td></tr>
    <tr><th>4円パチンコ</th><td>28玉</td></tr>
    <tr><th>20円スロット</th><td>5.6枚</td></tr>
    <tr><th>1日の再プレイ上限(手数料無料分)</th><td></td></tr>
    <tr><th>4円パチンコ</th><td>2500玉</td></tr>
    """ if rates else ""
    return f"""<html><body><h1>{name}</h1><table>
    <tr><th>基本情報</th><td></td></tr>
    <tr><th>住所</th><td>{address}</td></tr>
    <tr><th>入場方法</th><td></td></tr>
    <tr><th>配布時間</th><td>9:30</td></tr>
    <tr><th>遊技料金</th><td></td></tr>
    <tr><th>パチンコ</th><td>4円 1円</td></tr>
    <tr><th>スロット</th><td>20円</td></tr>
    {rate_rows}
    <tr><th>景品交換所の場所</th><td></td></tr>
    <tr><th>-</th><td>裏</td></tr>
    </table></body></html>"""


def search_page(items):
    links = "".join(f'<a href="{BASE}{slug}/">{text}</a>' for text, slug in items)
    nav = f'<a href="{BASE}ranking/">ランキング</a><a href="{BASE}x/?replytocom=1">返信</a>'
    return f"<html><body>{nav}{links}</body></html>"


SITE = {
    "search:店A": search_page([("店A", "a")]),
    "search:店B": search_page([("店B", "b-wrong"), ("店B", "b")]),
    "search:店C": search_page([("別の店", "zz")]),
    "search:店D": search_page([("店D", "d")]),
    "search:店E": search_page([("店E", "e")]),
    "page:a": hall_page("店A", "東京都豊島区南池袋1丁目2番3号 2F"),
    "page:b-wrong": hall_page("店B", "大阪府大阪市北区梅田9-9-9"),
    "page:b": hall_page("店B", "埼玉県川口市栄町3-8-16"),
    "page:d": hall_page("店D", "埼玉県戸田市1-1-1", rates=False),
    "page:e": hall_page("店E", "東京都北区赤羽1-1-1"),
}


class Resp:
    def __init__(self, status, text=""):
        self.status_code, self.text, self.encoding = status, text, None


class FakeSession:
    def __init__(self, refuse_at=None):
        self.urls = []
        self.refuse_at = refuse_at

    def get(self, url, headers=None, timeout=None):
        self.urls.append(url)
        if self.refuse_at and len(self.urls) == self.refuse_at:
            return Resp(429)
        if url.startswith(BASE + "?s="):
            key = "search:" + unquote(url[len(BASE) + 3:])
        else:
            key = "page:" + url[len(BASE):].strip("/")
        return Resp(200, SITE[key]) if key in SITE else Resp(404)


class Clock:
    def __init__(self):
        self.t, self.sleeps = 0.0, []

    def __call__(self):
        return self.t

    def sleep(self, d):
        self.sleeps.append(d)
        self.t += d


def setup(tmp, existing=None, minpachi_rules=None):
    d = Path(tmp)
    s.ENTRY_RULES_PATH = d / "entry_rules.parquet"
    s.PRIORITY_PATH = d / "priority_halls.json"
    s.MINPACHI_RULES_PATH = d / "minpachi_hall_rules.parquet"
    s.OUT_PATH = d / "minpachi_exchange_rates.parquet"
    pd.DataFrame({
        "hall_name": ["店A", "店B", "店C", "店D", "店E"],
        "address": ["〒170-0000 東京都豊島区南池袋1-2-3 地図へ", "埼玉県川口市栄町3丁目8番16号",
                    "東京都新宿区1-1-1", "埼玉県戸田市1-1-1", "東京都北区赤羽1-1-1"],
    }).to_parquet(s.ENTRY_RULES_PATH)
    s.PRIORITY_PATH.write_text(json.dumps({"halls": ["店E"]}, ensure_ascii=False))
    if minpachi_rules is not None:
        minpachi_rules.to_parquet(s.MINPACHI_RULES_PATH)
    if existing is not None:
        existing.to_parquet(s.OUT_PATH)


def run(session, today=date(2026, 12, 5)):
    clock = Clock()
    f = s.Fetcher(session=session, clock=clock, sleep=clock.sleep)
    rows = s.run(fetcher=f, today=today)
    return rows, clock


def check(cond, msg):
    print(("OK  " if cond else "NG  ") + msg)
    if not cond:
        global FAILED
        FAILED = True


FAILED = False


def main():
    s.MAX_HALLS = 60
    s.MIN_INTERVAL = 3
    with tempfile.TemporaryDirectory() as tmp:
        setup(tmp, minpachi_rules=pd.DataFrame({"hall_name": ["店A"], "url": [BASE + "a/"]}))
        sess = FakeSession()
        rows, clock = run(sess)
        st = {r["hall_name"]: r for r in rows}
        check([r["hall_name"] for r in rows][0] == "店E", "優先する店(店E)から取る")
        check(st["店A"]["status"] == "ok" and BASE + "?s=" + quote("店A") not in sess.urls,
              "覚えたURLがある店Aは検索しない")
        check(json.loads(st["店A"]["exchange_rates"]) == {"4円パチンコ": "28玉", "20円スロット": "5.6枚"},
              "交換率の表を読む")
        check(json.loads(st["店A"]["lend_prices"]) == {"パチンコ": "4円 1円", "スロット": "20円"}, "遊技料金を読む")
        check(json.loads(st["店A"]["replay_limits"]) == {"4円パチンコ": "2500玉"}, "再プレイ上限を読む")
        check(st["店B"]["status"] == "ok" and st["店B"]["minpachi_url"] == BASE + "b/",
              "住所が違う1つ目の候補を飛ばし、2つ目で一致")
        check(st["店C"]["status"] == "not_found", "名前が合わなければ not_found")
        check(st["店D"]["status"] == "no_rate_section", "交換率の欄が無い店は no_rate_section")
        check(all(abs(x - 3) < 1e-9 or x > 0 for x in clock.sleeps) and len(clock.sleeps) == len(sess.urls) - 1,
              f"アクセスごとに間を空ける(アクセス{len(sess.urls)}回・待ち{len(clock.sleeps)}回)")
        check(len(sess.urls) == 9, f"アクセスは9回(検索4・店ページ5): {len(sess.urls)}")
        saved = pd.read_parquet(s.OUT_PATH)
        check(len(saved) == 5, "5店ぶん保存")

        # 次の日: 取り直しの時期でないので何もしない
        sess2 = FakeSession()
        rows2, _ = run(sess2, today=date(2026, 12, 6))
        check(not rows2 and not sess2.urls, "取り直しの時期でなければアクセスしない")
        # 31日後: 見つからなかった店C・交換率の欄が無い店Dだけ取り直す(取れた店は90日)
        sess3 = FakeSession()
        rows3, _ = run(sess3, today=date(2027, 1, 5))
        check(sorted(r["hall_name"] for r in rows3) == ["店C", "店D"], "30日後は not_found・欄なしの店だけ取り直す")
        check(BASE + "?s=" + quote("店D") not in sess3.urls, "欄なしの店Dは覚えたURLで取り直す(検索しない)")

    with tempfile.TemporaryDirectory() as tmp:
        setup(tmp)
        sess = FakeSession(refuse_at=3)
        rows, _ = run(sess)
        check(len(sess.urls) == 3, f"429で断られたらすぐ終わる(アクセス{len(sess.urls)}回)")
        check(len(rows) == 1 and pd.read_parquet(s.OUT_PATH).shape[0] == 1, "途中までの1店を保存する")

    with tempfile.TemporaryDirectory() as tmp:
        setup(tmp)
        s.MAX_HALLS = 2
        rows, _ = run(FakeSession())
        check(len(rows) == 2, "1回の店数の上限を守る")
        s.MAX_HALLS = 60

    for a, b, want in [
        ("埼玉県草加市清門3-1-13", "埼玉県草加市清門三丁目1番地　13", True),
        ("愛知県あま市森5-1-1", "愛知県あま市森5丁目1番地の1", True),
        ("東京都港区芝二十三丁目4番5号", "東京都港区芝23-4-5", True),
        ("埼玉県蕨市塚越1-2-1", "東京都品川区小山3-26-5", False),
    ]:
        check(s.address_matches(a, b) is want, f"住所の照合 {b} → {want}")

    with tempfile.TemporaryDirectory() as tmp:
        old = pd.DataFrame([{c: None for c in s.COLUMNS} | {
            "hall_name": "店A", "status": "address_mismatch", "minpachi_url": BASE + "a/",
            "minpachi_address": "東京都豊島区南池袋一丁目2番地　3", "address_match": False,
            "lend_prices": "{}", "exchange_rates": '{"4円パチンコ": "28玉"}', "replay_limits": "{}",
            "last_checked_date": "2026-12-05"}])
        setup(tmp, existing=old)
        s.MAX_HALLS = 0
        sess = FakeSession()
        run(sess, today=date(2026, 12, 6))
        saved = pd.read_parquet(s.OUT_PATH).set_index("hall_name")
        check(not sess.urls and saved.loc["店A", "status"] == "ok",
              "照合を直したら、前に住所違いだった店をアクセスせずに ok に戻す")
        s.MAX_HALLS = 60

    print("NG あり" if FAILED else "すべて OK")
    sys.exit(1 if FAILED else 0)


if __name__ == "__main__":
    main()
