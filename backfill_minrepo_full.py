"""
本番用: halls_export.csv に載っている全店舗(392店舗)について、
過去1年分の台番号別データ(機種名・差枚・G数)をmin-repo.comから取得し、
リポジトリ内のファイル(data/配下)に保存する。

外部DB(Supabase/Turso等)には依存せず、進捗もデータもすべてこのリポジトリに
コミットする形で永続化する。GitHub Actions側がこのスクリプト実行後に
data/配下の変更をコミット・プッシュする想定(ワークフローYAML参照)。

出力ファイル:
  data/backfill_progress.json          店舗ごとの進捗状態
  data/daily_unit_data/YYYY-MM.parquet 月ごとの台データ(zstd圧縮、列指向)
    列: hall_name, play_date, machine_name, unit_number, diff, games, site_out_rate
    (site_out_rateはサイト表示の出率そのもの。2026-11-24以降に取得した行のみ
     値が入り、それ以前の行はNaN。games*3とdiffからの復元値と表示値が
     本当に一致するかを全件で検証するため保存するようにした)

パイロット検証(pilot_backfill_minrepo.py)で確認した以下の対策を組み込んでいる:
  - Bot対策のJSチャレンジ2種への対応
    (admin-ajax.phpにnonce POSTするタイプ / レスポンス中のJSに直接
     $.cookie('_d2', ...) と書かれているタイプ)
  - ?kishu=allページ(全台データ一覧)を使い、1日1店舗あたり2リクエストに抑える
  - レート制限(空レスポンス)を検知したらセッションを作り直してリトライする

=== 2026-11版の変更点: 「過去の結果」一覧方式への移行 ===
以前は記事ページの「前日」リンクを1日ずつ辿る方式だったが、サイト側の
記事欠番(取材が無かった日)に遭遇すると「前日リンクが見つからない」と
誤判定し、本来はまだ続く履歴を早期に終了扱いにしてしまう問題が判明した
(実例: パーラースーパーセブン新中野店が99日で誤停止、実際は400日超
遡れた)。タグページの「過去の結果」一覧テーブルは日付とURLのペアを
1ページで数百件まとめて持っているため、これを使えば欠番があっても
後続の日付を取得できる。進捗もnext_url(鎖の次のリンク)ではなく
oldest_processed_date(どの日付まで遡り済みか)で管理するよう変更した。

392店舗×365日は現在のペース(丁寧な間隔)だと合計で数ヶ月かかる規模のため、
1回の起動ではTIME_BUDGET_SECONDS秒だけ処理して進捗をdata/backfill_progress.json
に保存し、続きは次回の起動時に自動で再開する。
GitHub Actionsで繰り返し起動し、全店舗が完了するまで少しずつ進める想定。

実行方法:
    python3 backfill_minrepo_full.py

二重起動防止は、GitHub Actions側のconcurrency設定(ワークフローYAML)で
行う想定のため、このスクリプト自体にはロック機構を持たせていない。
"""
import csv
import json
import os
import random
import re
import sys
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from bs4 import BeautifulSoup

SCRIPT_DIR = Path(__file__).resolve().parent
HALLS_CSV = SCRIPT_DIR / "halls_export.csv"
DATA_DIR = SCRIPT_DIR / "data"
UNIT_DATA_DIR = DATA_DIR / "daily_unit_data"
PROGRESS_PATH = DATA_DIR / "backfill_progress.json"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    )
}

DAYS_BACK = 365
TIME_BUDGET_SECONDS = 600  # 1回の起動でこの秒数を超えたら中断して次回に持ち越す
HALL_TIME_BUDGET_SECONDS = 60  # 1店舗にこの秒数以上かけたら見切りをつけて次の店舗に進む
# (一覧方式になり1回の訪問で多くの日数をまとめて処理できるようになったため、
#  以前の30秒よりは少し長めに確保している)
# (実測で判明した問題への対策: ?kishu=allページは1IPあたり非常に厳しいレート制限が
#  あり、数日〜数十日分連続で失敗することがある。この上限がないと、リストの手前に
#  ある詰まった店舗がTIME_BUDGET_SECONDS全体を使い切ってしまい、後続の店舗が
#  何時間経っても一度も処理されない事態が実際に発生した。)

# === 日次シンク(直近データの巡回チェック)用の予算 ===
# バックフィル(過去を遡る処理)が店舗数分の時間を使い切ると、既にdone/in_progress
# になった店舗の「今日・昨日の新しい結果」が永遠に取得されなくなる問題があった
# (oldest_processed_dateより古い日しか見ないため、一覧の新しい側は二度と見ない)。
# これを防ぐため、全体予算の後半SYNC_RESERVED_SECONDS秒は必ずシンク専用に確保し、
# バックフィルがどれだけ詰まっていてもシンクが毎回必ず少しは進むようにする。
SYNC_RESERVED_SECONDS = 150
SYNC_HALL_TIME_BUDGET_SECONDS = 30

_session = requests.Session()
_start_time = time.time()

# このプロセス内で新たに取得した台データを溜めておき、最後にまとめて
# Parquetファイルへマージ書き込みする(1行ごとのI/Oを避けるため)。
_collected_rows = []


def backfill_time_left():
    """バックフィル(過去を遡る処理)フェーズに使える残り時間。
    全体予算からシンク専用の予約分を引いてあるため、バックフィルがどれだけ
    続いてもシンクフェーズの取り分は必ず残る。"""
    return (TIME_BUDGET_SECONDS - SYNC_RESERVED_SECONDS) - (time.time() - _start_time)


def overall_time_left():
    """シンクフェーズ用。バックフィルが早く終わった分の余り時間も使える。"""
    return TIME_BUDGET_SECONDS - (time.time() - _start_time)


def _ensure_challenge_solved(resp: requests.Response):
    """チャレンジページ(JSリダイレクト)が返ってきていたら突破してCookieを取得する。
    このサイトのチャレンジには2パターンある:
      1. admin-ajax.phpにnonce付きPOSTしてCookieを発行してもらうタイプ
         (記事ページ等で発生)
      2. レスポンス中のJSに直接 $.cookie('_d2', '値', ...) と書かれていて、
         それをそのままセットしてリロードさせるタイプ(タグ一覧ページ等で発生)
    """
    m = re.search(r"action=w_scd_n&_ajax_nonce=([a-f0-9]+)", resp.text)
    if m:
        _count_request()
        _pace()
        try:
            _session.post(
                "https://min-repo.com/wp-admin/admin-ajax.php",
                headers=HEADERS,
                data={"action": "w_scd_n", "_ajax_nonce": m.group(1)},
                timeout=15,
            )
        finally:
            _pacing_after_request()
        return True

    m = re.search(r"\$\.cookie\(\s*'_d2'\s*,\s*'([^']+)'", resp.text)
    if m:
        _session.cookies.set("_d2", m.group(1), domain=".min-repo.com", path="/")
        return True

    return False


SITE_COOLDOWN_PATH = DATA_DIR / "minrepo_site_cooldown.json"  # サイト全体の休止期限(全収集スクリプト共通、commitする)
SITE_ERROR_LIMIT = 5        # サーバーエラー(5xx)がこの回数続いたら、サイトに断られているとみなして全収集を止める
SITE_SHORT_LIMIT = 6        # 最初に取るページ(タグ・記事など、Refererなし)が別々に6つ続けて空でも同じく止める
FOLLOWUP_SHORT_LIMIT = 12   # 続けて取るページ(台・全台一覧・機種、Refererあり)は間をあけると空になることがある(11/17の検証)ので、
                            # 断られた判定には使わず、念のため別々に12続けて空なら止める
# 休止は「断られたら15分待って1回だけ試す。だめなら30分→60分→120分」(2026-12-03、以前は一律2時間)。
# 試しの1回が通れば普通に再開。再開して60分以内にまた断られたら、前回の1段上から始める。
COOLDOWN_STEPS_MIN = [120, 240, 480]   # 2026-12-09: 断られたら最初から2時間休む(以前は15分から)
COOLDOWN_ESCALATE_WITHIN_MIN = 60
COOLDOWN_HISTORY_PATH = DATA_DIR / "minrepo_cooldown_history.jsonl"
_consecutive_5xx = 0
_consecutive_short = 0
_last_short_url = None
_consecutive_short_f = 0
_last_short_url_f = None

# 空だったページの記録(2026-11-30)。11/30は同じ2ページ(トワーズ青梅IC店のタグページ・やすだ朝霞店の11/29の記事)が
# 空のまま、休止明けのたびに取りに行かれ、そのたびに「空ページ6回」で2時間休止になっていた(1日5回)。
# 1ページを3回取り直すと3回分に数えていたのも原因。→ 空だったページは24時間取りに行かない・同じページの取り直しは
# 1回と数える(休止は「別々のページが6回続けて空」のとき)・空ページの取り直しは1回まで。
EMPTY_URLS_PATH = DATA_DIR / "minrepo_empty_urls.json"
EMPTY_URL_SKIP_HOURS = 24
SHORT_PAGE_MAX_ATTEMPTS = 2   # 空ページのときの取得回数の上限(最初の1回+取り直し1回)


class _SkippedResponse:
    """24時間以内に空だったページの代わりに返す、中身の無い応答(アクセスはしない・回数にも数えない)。"""
    status_code = 0
    text = ""
    content = b""
    encoding = "utf-8"

    def __init__(self, url):
        self.url = url

    def raise_for_status(self):
        pass

# みんレポへのアクセス数の上限(全スクリプト合計、日本時間で数える)。2026-11-28 に一時ブロックされたため設けた。
# 毎日の更新に要る量は 全台データ 約1,500回/日 + 台ごとのBB/RB 約3,800回/日 の見込み。
BUDGET_PATH = DATA_DIR / "minrepo_request_budget.json"
DAILY_REQUEST_CAP = int(os.environ.get("MINREPO_DAILY_CAP", "2500"))   # 2026-12-09 6000→2500(再開後の量を抑える)
HOURLY_REQUEST_CAP = int(os.environ.get("MINREPO_HOURLY_CAP", "250"))  # 2026-12-09 400→250


class SiteUnavailable(BaseException):
    """この回の取得をやめる合図(サイトがエラー/空ページを返し続けている、またはアクセス数の上限に達した)。
    店舗・日ごとの `except Exception` で握りつぶされず最上位まで抜けるよう BaseException にしてある。"""


class BudgetExhausted(SiteUnavailable):
    """1日/1時間のアクセス数の上限に達した(サイト側の問題ではないので休止期限は書かない)。"""


def jst_now():
    return datetime.now(timezone.utc) + timedelta(hours=9)


# ---- 一時停止(2026-12-05) ----
# 記事ページに確認ページ(約408バイト)が返り続けた(12/4: 1,165回中1,154回、12/5: 443回すべて)ため、全収集を止める。
# 止めている間は PROBE_EVERY_H 時間に1回だけ、決めた記事ページ(probe_url)を1回取って試す。
# 試しが通り、かつ止めてから MIN_HOLD_H 時間たっていれば再開。通らない間は止め続ける(自動では期限切れにしない)。
# 経過は minrepo_hold.json の probes と minrepo_cooldown_history.jsonl。
HOLD_PATH = DATA_DIR / "minrepo_hold.json"


def _hold_state():
    try:
        st = json.loads(HOLD_PATH.read_text())
    except Exception:
        return None
    return None if st.get("lifted") else st


def _hold_next_probe(st):
    if st.get("probe_once"):  # 1回だけ試す(2026-12-10): 次の実行ですぐ試し、試したら probe_once を消す
        return datetime(2000, 1, 1, tzinfo=timezone.utc)
    if st.get("no_probe"):  # 完全停止(2026-12-09): 試しもしない。解除は minrepo_hold.json の no_probe を外すか lifted を書く
        return datetime(9999, 1, 1, tzinfo=timezone.utc)
    last = st.get("last_probe") or st["since"]
    return datetime.fromisoformat(last) + timedelta(hours=float(st.get("probe_every_h", 6)))


def _hold_probe():
    """一時停止中で試しの時刻が来ていれば、記事ページを1回だけ取って試す。通って最低期間を過ぎていれば解除。
    解除できなければ SiteUnavailable を投げる(その実行ではこれ以上アクセスしない)。"""
    st = _hold_state()
    if not st:
        return
    now = datetime.now(timezone.utc)
    if _hold_next_probe(st) > now:
        raise SiteUnavailable(f"みんレポ一時停止中(次の試し {_hold_next_probe(st):%m-%d %H:%M}UTC)")
    def _get_solved(u, referer=None):
        h = dict(HEADERS)
        if referer:
            h["Referer"] = referer
        r = _get(u, h)
        r.encoding = "utf-8"
        if r.status_code < 500 and _ensure_challenge_solved(r):
            r = _get(u, h)
            r.encoding = "utf-8"
        return r

    rec = {}
    url = st.get("probe_url")
    if st.get("probe_hall"):  # 2026-12-07: 手元に残した古いリンクではなく、店の一覧ページから今の最新記事のリンクを取って試す
        tag_url = f"https://min-repo.com/tag/{quote(st['probe_hall'], safe='')}/"
        tr = _get_solved(tag_url)
        rec["tag"] = {"status": tr.status_code, "bytes": len(tr.content)}
        links = []
        if len(tr.text) >= 2000:
            for a in BeautifulSoup(tr.text, "html.parser").select(".table_wrap table tr a[href]"):
                links.append((a.get_text(strip=True), a["href"]))
        if links:
            rec["tag"]["latest"] = links[0][0]
            href = links[0][1]
            url = href if href.startswith("http") else f"https://min-repo.com{href}"
            resp = _get_solved(url, referer=tag_url)   # 一覧ページのリンクから開く(実際にたどった道筋どおりの Referer)
        else:
            resp = tr
            url = tag_url
    else:
        resp = _get_solved(url)
    if len(resp.text) < 2000:  # 何が返ってきているかを見るため、短いページは先頭だけ残す
        rec["head"] = re.sub(r"\s+", " ", resp.text)[:300]
    ok = resp.status_code < 500 and len(resp.text) >= 2000
    st["last_probe"] = now.isoformat(timespec="seconds")
    st.setdefault("probes", []).append({"t": st["last_probe"], "ok": ok, "url": url, "status": resp.status_code, "bytes": len(resp.content), **rec})
    min_until = datetime.fromisoformat(st["since"]) + timedelta(hours=float(st.get("min_hold_h", 24)))
    if st.pop("probe_once", None):
        pass  # 1回だけの試しは、通っても解除しない(完全停止 no_probe のまま)
    elif ok and now >= min_until and not st.get("no_probe"):
        st["lifted"] = now.isoformat(timespec="seconds")
    HOLD_PATH.write_text(json.dumps(st, ensure_ascii=False, indent=1))
    _cooldown_history({"event": "hold_probe_ok" if ok else "hold_probe_ng", "url": url, "status": resp.status_code,
                       "bytes": len(resp.content), "lifted": bool(st.get("lifted"))})
    if not st.get("lifted"):
        raise SiteUnavailable(f"みんレポ一時停止中(試しは{'通った・最低期間の前' if ok else '断られた'})")
    print(f"    (一時停止の試しが通ったので再開: {url})")


def site_cooldown_until():
    st = _hold_state()
    if st:  # 一時停止中: 次の試しの時刻までは休止と同じ扱い(試しの時刻が来たら fetch() の最初で試す)
        nxt = _hold_next_probe(st)
        if nxt > datetime.now(timezone.utc):
            return nxt
    try:
        st = json.loads(SITE_COOLDOWN_PATH.read_text())
        until = datetime.fromisoformat(st["until"])
    except Exception:
        return None
    if st.get("resolved"):   # 試しの1回が通って解除済みなら、期限前でも休止ではない
        return None
    return until if until > datetime.now(timezone.utc) else None


def _cooldown_state():
    try:
        return json.loads(SITE_COOLDOWN_PATH.read_text())
    except Exception:
        return {}


def _cooldown_history(event: dict):
    try:
        rec = {"t": datetime.now(timezone.utc).isoformat(timespec="seconds"), **event,
               "interval_s": _pacing_load().get("interval")}
        with open(COOLDOWN_HISTORY_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        pass


def _start_site_cooldown(reason: str, url: str, level: int = None, count_refusal: bool = True):
    """休止を始める。level=None なら、前回の休止が明けて60分以内なら1段上、それ以外は15分から。
    count_refusal=False(休止明けの試しの1回が断られた場合)は、同じ断られ方の続きなので間隔の試験では数えない。"""
    prev = _cooldown_state()
    now = datetime.now(timezone.utc)
    if level is None:
        level = 0
        try:
            if prev.get("resolved_at") and now - datetime.fromisoformat(prev["resolved_at"]) < timedelta(minutes=COOLDOWN_ESCALATE_WITHIN_MIN):
                level = int(prev.get("level", 0)) + 1
        except Exception:
            pass
    level = min(level, len(COOLDOWN_STEPS_MIN) - 1)
    minutes = COOLDOWN_STEPS_MIN[level]
    until = now + timedelta(minutes=minutes)
    SITE_COOLDOWN_PATH.write_text(json.dumps({"until": until.isoformat(), "reason": reason, "last_url": url, "level": level,
                                              "minutes": minutes, "started": now.isoformat(), "resolved": False}, ensure_ascii=False))
    _cooldown_history({"event": "start", "reason": reason, "level": level, "minutes": minutes, "url": url})
    if count_refusal:
        _pacing_on_refusal()
    raise SiteUnavailable(f"{reason}。{minutes}分休止({until:%m-%d %H:%M}UTCまで)。明けたら1回だけ試す")


def _probe_pending():
    """休止が明けた後、まだ試しの1回をしていない状態か。"""
    st = _cooldown_state()
    if not st or st.get("resolved", True):
        return None
    try:
        return st if datetime.fromisoformat(st["until"]) <= datetime.now(timezone.utc) else None
    except Exception:
        return None


def _probe_resolved(st: dict, url: str):
    st = dict(st, resolved=True, resolved_at=datetime.now(timezone.utc).isoformat())
    SITE_COOLDOWN_PATH.write_text(json.dumps(st, ensure_ascii=False))
    _cooldown_history({"event": "probe_ok", "level": st.get("level"), "url": url})


# ---- 一定間隔の試験(2026-12-03) ----
# 全スクリプトの全アクセスを「前のアクセスから最低 interval 秒あける」。10秒から始め、断られずに
# PACING_STAGE_REQUESTS 回続いたら次の段(短い間隔)へ。同じ段で2回断られたら1段戻して、そこで止める(settled)。
# 10秒でも2回断られたら15秒にして止める。状態と経過は data/minrepo_pacing.json。1日/1時間の上限はそのまま。
PACING_PATH = DATA_DIR / "minrepo_pacing.json"
LAST_REQUEST_PATH = DATA_DIR / "minrepo_last_request.txt"
PACING_STEPS = [10.0, 6.0, 4.0, 3.0, 2.0, 1.5, 1.0]
PACING_STAGE_REQUESTS = 1500
PACING_REFUSALS_TO_SETTLE = 2
_last_request_t = None


def _pacing_load():
    try:
        return json.loads(PACING_PATH.read_text())
    except Exception:
        return {"stage": 0, "interval": PACING_STEPS[0], "count": 0, "refusals": 0, "settled": False, "limit": None,
                "started": datetime.now(timezone.utc).isoformat(timespec="seconds"), "history": []}


def _pacing_save(p):
    try:
        PACING_PATH.write_text(json.dumps(p, ensure_ascii=False, indent=1))
    except Exception:
        pass


def _pace():
    """前のアクセス(他のスクリプト・前回の実行も含む)から interval 秒たつまで待つ。"""
    global _last_request_t
    if _last_request_t is None:
        try:
            _last_request_t = float(LAST_REQUEST_PATH.read_text().strip())
        except Exception:
            _last_request_t = 0.0
    override = os.environ.get("MINREPO_PACING_OVERRIDE")   # 短時間の間隔テスト(pacing_quick_test.py)用。本番の試験の段は動かさない
    wait = _last_request_t + float(override or _pacing_load().get("interval", PACING_STEPS[0])) - time.time()
    if wait > 0:
        time.sleep(wait)


def _pacing_after_request():
    global _last_request_t
    _last_request_t = time.time()
    try:
        LAST_REQUEST_PATH.write_text(f"{_last_request_t:.3f}")
    except Exception:
        pass
    if os.environ.get("MINREPO_PACING_OVERRIDE"):
        return
    p = _pacing_load()
    p["count"] = p.get("count", 0) + 1
    if not p.get("settled") and p["count"] >= PACING_STAGE_REQUESTS and p.get("stage", 0) < len(PACING_STEPS) - 1:
        p["history"].append({"t": datetime.now(timezone.utc).isoformat(timespec="seconds"), "event": "passed",
                             "interval": p["interval"], "requests": p["count"], "refusals": p.get("refusals", 0)})
        p["stage"] += 1
        p["interval"] = PACING_STEPS[p["stage"]]
        p["count"], p["refusals"] = 0, 0
        print(f"[間隔の試験] {p['history'][-1]['interval']}秒で{PACING_STAGE_REQUESTS}回断られなかったので {p['interval']}秒へ")
    _pacing_save(p)


def _pacing_on_refusal():
    if os.environ.get("MINREPO_PACING_OVERRIDE"):
        return
    p = _pacing_load()
    if p.get("settled"):
        return
    p["refusals"] = p.get("refusals", 0) + 1
    p["count"] = 0       # 次の段へ進むには、また断られずに PACING_STAGE_REQUESTS 回続く必要がある
    ev = {"t": datetime.now(timezone.utc).isoformat(timespec="seconds"), "event": "refused", "interval": p["interval"],
          "refusals": p["refusals"]}
    if p["refusals"] >= PACING_REFUSALS_TO_SETTLE:
        p["limit"] = p["interval"]
        if p.get("stage", 0) > 0:
            p["stage"] -= 1
            p["interval"] = PACING_STEPS[p["stage"]]
        else:
            p["interval"] = 15.0
        p["settled"] = True
        ev["event"] = "settled"
        ev["new_interval"] = p["interval"]
        print(f"[間隔の試験] {p['limit']}秒で{p['refusals']}回断られたので {p['interval']}秒に戻して固定")
    p["history"].append(ev)
    _pacing_save(p)


def request_budget():
    """今日(日本時間)のアクセス数 {"date", "total", "hours": {時: 回数}}"""
    today = jst_now().date().isoformat()
    try:
        b = json.loads(BUDGET_PATH.read_text())
    except Exception:
        b = {}
    return b if b.get("date") == today else {"date": today, "total": 0, "hours": {}}


REQUEST_DAILY_PATH = DATA_DIR / "minrepo_request_daily.jsonl"   # 日ごとのアクセス数の記録(日付が変わった最初のアクセスで前日分を足す)


def _count_request():
    """1回のアクセスを数える。上限を超えるなら送らずに BudgetExhausted を投げる。"""
    try:
        raw = json.loads(BUDGET_PATH.read_text())
        if raw.get("date") and raw["date"] != jst_now().date().isoformat():
            with open(REQUEST_DAILY_PATH, "a", encoding="utf-8") as f:
                f.write(json.dumps(raw, ensure_ascii=False) + "\n")
    except Exception:
        pass
    b = request_budget()
    hour = f"{jst_now().hour:02d}"
    if b["total"] >= DAILY_REQUEST_CAP:
        raise BudgetExhausted(f"今日のアクセス上限({DAILY_REQUEST_CAP}回)に達したため終了")
    if b["hours"].get(hour, 0) >= HOURLY_REQUEST_CAP:
        raise BudgetExhausted(f"この1時間のアクセス上限({HOURLY_REQUEST_CAP}回)に達したため終了")
    b["total"] += 1
    b["hours"][hour] = b["hours"].get(hour, 0) + 1
    BUDGET_PATH.write_text(json.dumps(b))


# アクセスの記録(2026-12-03): 空ページ・5xxが「アクセスが多すぎて断られている」ためかを確かめるため、
# 1回ごとに時刻・ページの種類・ステータス・本文の長さ・応答時間・待ってほしい合図(Retry-After)を記録する。
# アクセスは増やさない。日本時間の日付ごとのファイルで、14日より古いものは消す。
FETCH_LOG_DIR = DATA_DIR / "minrepo_fetch_log"
FETCH_LOG_KEEP_DAYS = 14
_fetch_log_pruned = False


def _page_kind(url: str) -> str:
    if "/tag/" in url:
        return "tag"
    if "?num=" in url:
        return "unit"
    if "kishu=all" in url:
        return "all"
    if "kishu=" in url:
        return "kishu"
    return "article"


def _log_fetch(url: str, resp, elapsed: float, error: str = None):
    global _fetch_log_pruned
    try:
        FETCH_LOG_DIR.mkdir(parents=True, exist_ok=True)
        if not _fetch_log_pruned:
            limit = (jst_now() - timedelta(days=FETCH_LOG_KEEP_DAYS)).date().isoformat()
            for p in FETCH_LOG_DIR.glob("*.jsonl"):
                if p.stem < limit:
                    p.unlink()
            _fetch_log_pruned = True
        rec = {"t": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
               "s": Path(sys.argv[0]).stem, "k": _page_kind(url), "u": url.replace("https://min-repo.com", ""),
               "st": getattr(resp, "status_code", None), "n": len(resp.content) if resp is not None else None,
               "ms": round(elapsed * 1000)}
        if resp is not None:
            for h in ("Retry-After", "Server", "CF-Cache-Status", "X-RateLimit-Remaining"):
                if resp.headers.get(h):
                    rec[h] = resp.headers.get(h)
        if error:
            rec["err"] = error[:200]
        with open(FETCH_LOG_DIR / f"{jst_now().date().isoformat()}.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        pass   # 記録の失敗で収集を止めない


def _get(url: str, headers: dict) -> requests.Response:
    _count_request()
    _pace()
    t0 = time.time()
    try:
        resp = _session.get(url, headers=headers, timeout=15)
    except Exception as e:
        _pacing_after_request()
        _log_fetch(url, None, time.time() - t0, f"{type(e).__name__}: {e}")
        raise
    _pacing_after_request()
    _log_fetch(url, resp, time.time() - t0)
    return resp


def _note_status(resp: requests.Response, url: str):
    """5xxが続いたら休止期限を書いて SiteUnavailable を投げる。それ以外は従来どおり raise_for_status。"""
    global _consecutive_5xx
    if resp.status_code >= 500:
        _consecutive_5xx += 1
        if _consecutive_5xx >= SITE_ERROR_LIMIT:
            _start_site_cooldown(f"{resp.status_code}が{_consecutive_5xx}回連続", url)
    else:
        _consecutive_5xx = 0
    resp.raise_for_status()


def _note_length(resp: requests.Response, url: str, followup: bool = False):
    """本文の無い短いページが続いたら(断られているサイン)休止期限を書いて止める。
    同じページの取り直しは1回と数える。最初に取るページ(Refererなし)は別々に SITE_SHORT_LIMIT 回、
    続けて取るページ(Refererあり。間をあけると空になることがある)は FOLLOWUP_SHORT_LIMIT 回続けて空なら休止。"""
    global _consecutive_short, _last_short_url, _consecutive_short_f, _last_short_url_f
    if followup:
        if len(resp.text) < 2000:
            if url != _last_short_url_f:
                _consecutive_short_f += 1
                _last_short_url_f = url
            if _consecutive_short_f >= FOLLOWUP_SHORT_LIMIT:
                _start_site_cooldown(f"続けて取るページが別々に{_consecutive_short_f}回続けて空", url)
        else:
            _consecutive_short_f = 0
            _last_short_url_f = None
        return
    if len(resp.text) < 2000:
        if url != _last_short_url:
            _consecutive_short += 1
            _last_short_url = url
        if _consecutive_short >= SITE_SHORT_LIMIT:
            _start_site_cooldown(f"別々のページが{_consecutive_short}回続けて空", url)
    else:
        _consecutive_short = 0
        _last_short_url = None


def _load_empty_urls():
    """{URL: 空だった時刻(UTC ISO)} のうち EMPTY_URL_SKIP_HOURS 以内のもの。"""
    try:
        d = json.loads(EMPTY_URLS_PATH.read_text())
    except Exception:
        return {}
    limit = datetime.now(timezone.utc) - timedelta(hours=EMPTY_URL_SKIP_HOURS)
    out = {}
    for u, t in d.items():
        try:
            if datetime.fromisoformat(t) > limit:
                out[u] = t
        except Exception:
            continue
    return out


def _mark_empty(url: str):
    d = _load_empty_urls()
    d[url] = datetime.now(timezone.utc).isoformat()
    EMPTY_URLS_PATH.write_text(json.dumps(d, ensure_ascii=False, indent=0, sort_keys=True))


def _recently_empty(url: str) -> bool:
    return url in _load_empty_urls()


def fetch(url: str, referer: str = None, retries: int = 3) -> requests.Response:
    """Bot対策のJSチャレンジを解決しつつページを取得する。

    このサイトは時間経過で回復するタイプのレート制限があるらしく、
    短時間にアクセスしすぎると本文の代わりに空レスポンス(200, 0バイト)が
    返ってくることがある。その場合はセッション(Cookie)を作り直して
    間隔を空けてリトライする。

    retriesは以前6だったが、実測で「?kishu=allは同一IPから連続アクセスすると
    数分単位では回復しない」ケースが確認できたため、深追いせず早めに見切りを
    つけて呼び出し元(process_hall)に判断を戻す値に減らしてある。
    """
    until = site_cooldown_until()
    if until:  # どのスクリプトからでも、休止中はアクセスしない
        raise SiteUnavailable(f"みんレポ休止中({until:%m-%d %H:%M}UTCまで)")
    _hold_probe()  # 一時停止中なら、試しの1回だけして、解除できなければここで止まる
    if _recently_empty(url):  # 24時間以内に空だったページは取りに行かない(呼び出し元には空ページとして返す)
        print(f"    (24時間以内に空だったページなので取りに行かない: {url})")
        return _SkippedResponse(url)
    headers = dict(HEADERS)
    if referer:
        headers["Referer"] = referer
    probe = _probe_pending()
    if probe:  # 休止明けの試しの1回: 取り直さず、通れば再開・だめなら次の段の休止
        resp = _get(url, headers)
        resp.encoding = "utf-8"
        if resp.status_code < 500 and _ensure_challenge_solved(resp):
            resp = _get(url, headers)
            resp.encoding = "utf-8"
        if resp.status_code >= 500 or len(resp.text) < 2000:
            _cooldown_history({"event": "probe_ng", "level": probe.get("level"), "url": url, "status": resp.status_code,
                               "bytes": len(resp.content)})
            _start_site_cooldown(f"休止明けの試しの1回も断られた({resp.status_code})", url, level=int(probe.get("level", 0)) + 1, count_refusal=False)
        _probe_resolved(probe, url)
        print(f"    (休止明けの試しの1回が通ったので再開: {url})")
        resp.raise_for_status()
        return resp
    resp = None
    attempts = max(1, min(retries, SHORT_PAGE_MAX_ATTEMPTS))
    for attempt in range(attempts):
        resp = _get(url, headers)
        _note_status(resp, url)
        resp.encoding = "utf-8"
        if _ensure_challenge_solved(resp):
            resp = _get(url, headers)
            _note_status(resp, url)
            resp.encoding = "utf-8"
        _note_length(resp, url, followup=referer is not None)
        if len(resp.text) >= 2000:
            return resp
        if attempt + 1 < attempts:
            _session.cookies.clear()
            time.sleep(6 + attempt * 6 + random.random() * 3)
    _mark_empty(url)
    return resp


def load_halls():
    with open(HALLS_CSV, encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    return [(r["minrepo_name"].strip() or r["name"].strip()) for r in rows]


def load_progress():
    """data/backfill_progress.json から全店舗分の進捗を読み込む"""
    if not PROGRESS_PATH.exists():
        return {}
    with open(PROGRESS_PATH, encoding="utf-8") as f:
        return json.load(f)


def save_progress(progress: dict):
    """進捗全体をdata/backfill_progress.jsonへ書き出す(実行の最後に1回呼ぶ)"""
    PROGRESS_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(PROGRESS_PATH, "w", encoding="utf-8") as f:
        json.dump(progress, f, ensure_ascii=False, indent=1, sort_keys=True)


def queue_unit_data(hall_name, play_date, unit_rows):
    """取得した台データをメモリ上に溜める(実際のファイル書き込みはflush_unit_dataで行う)"""
    for r in unit_rows:
        _collected_rows.append({
            "hall_name": hall_name,
            "play_date": play_date,
            "machine_name": r["machine_name"],
            "unit_number": r["unit_number"],
            "diff": r["diff"],
            "games": r["games"],
            "site_out_rate": r.get("site_out_rate"),
        })


def flush_unit_data():
    """_collected_rows を月ごとのParquetファイルへマージ書き込みする。
    既存ファイルがあれば読み込んで結合し、(hall_name, play_date, machine_name,
    unit_number)で重複排除してから書き戻す(再実行しても安全なようにupsert的に扱う)。
    """
    if not _collected_rows:
        print("新規データなし(flush_unit_data: スキップ)")
        return

    UNIT_DATA_DIR.mkdir(parents=True, exist_ok=True)
    new_df = pd.DataFrame(_collected_rows)
    new_df["play_date"] = pd.to_datetime(new_df["play_date"]).dt.date
    new_df["year_month"] = new_df["play_date"].apply(lambda d: f"{d.year:04d}-{d.month:02d}")

    key_cols = ["hall_name", "play_date", "machine_name", "unit_number"]
    for ym, group in new_df.groupby("year_month"):
        group = group.drop(columns="year_month")
        out_path = UNIT_DATA_DIR / f"{ym}.parquet"
        if out_path.exists():
            existing = pq.read_table(out_path).to_pandas()
            existing["play_date"] = pd.to_datetime(existing["play_date"]).dt.date
            combined = pd.concat([existing, group], ignore_index=True)
        else:
            combined = group
        combined = combined.drop_duplicates(subset=key_cols, keep="last")
        combined = combined.sort_values(["hall_name", "play_date", "unit_number"])
        table = pa.Table.from_pandas(combined, preserve_index=False)
        pq.write_table(table, out_path, compression="zstd", compression_level=15)
        print(f"  {out_path.name}: {len(combined)}行 ({out_path.stat().st_size/1024:.1f} KB)")


def get_date_url_list(hall_name: str):
    """タグページの「過去の結果」一覧テーブルから (日付ラベル, URL) の一覧を取得する。

    以前は記事ページの「前日」リンクを1日ずつ辿っていたが、サイト側の
    記事欠番(取材が無かった日)に遭遇すると「前日リンクが見つからない」と
    誤判定し、本来はまだ続く履歴を早期に終了扱いにしてしまう問題が判明した
    (実例: パーラースーパーセブン新中野店、99日で誤停止→実際は400日超)。
    タグページの一覧テーブルは日付とURLのペアを1ページで数百件まとめて
    持っているため、これを使えば欠番があっても後続の日付を取得できる。

    重要: この店名のタグページがmin-repo.com側に存在しない場合、サイトは
    エラーを返さず、トップページへリダイレクトする(以前は「取得したページに
    店名そのものが含まれているか」で判定していたが、これは誤り: タグの
    URLスラッグとページに表示される店名が異なることがよくあり
    [例: minrepo_name="ライブガーデン上尾スロット館"だがページ表示は
    「ライブガーデン上尾店」]、実在するタグを誤ってnot_found化する事故が
    発生した。そのため、最終URLがトップページそのものかどうかで判定する
    方式に変更した。これなら表示名を知らなくても確実に判定できる)。
    (もともとこのチェックを入れた理由: 14店舗で無関係な店舗のデータを
    取得していた事故があったため。リダイレクト判定でもこの事故は防げる)。

    もう一つ注意が必要な点: タグページ自体もレート制限で一時的に空/短い
    レスポンスを返すことがある。これを「店名が含まれていない=タグが
    存在しない」と誤判定すると、実在する店舗を誤ってnot_foundにしてしまい
    二度と取得されなくなる(実例: DAS小山など複数店舗で発生)。そのため、
    レスポンスが異常に短い場合はFalseを返して「今回は判定できなかった、
    次回再試行」であることを呼び出し元に伝え、Noneは「正常に取得できた
    上で店名が見当たらなかった(本当にタグが存在しない)」場合だけに使う。
    """
    tag_url = f"https://min-repo.com/tag/{quote(hall_name, safe='')}/"
    resp = fetch(tag_url)

    if len(resp.text) < 2000:
        return False  # 一時的な取得失敗の疑い。not_foundにはしない。

    if resp.url.rstrip("/") == "https://min-repo.com":
        return None

    soup = BeautifulSoup(resp.text, "html.parser")
    pairs = []
    for table in soup.select(".table_wrap table"):
        if "日付" not in table.get_text():
            continue
        for tr in table.select("tr"):
            a = tr.find("a", href=True)
            if not a:
                continue
            pairs.append((a.get_text(strip=True), a["href"]))
    return pairs


def parse_date_from_label(date_text: str, today: date):
    """一覧の日付ラベルから日付を確定する。
    「10/31(土)」のように年が無い場合は今年とみなす。
    「2025/12/31(水)」のように年が明記されている場合は必ずそれを使う
    (記事タイトルからの「今日基準で直近の過去」という推測に頼ると、
    1年以上遡った日付を誤って直近の年だと推測してしまうバグがあったため、
    一覧側の明示的な年号表記を優先する)。
    """
    m = re.match(r"(?:(\d{4})/)?(\d{1,2})/(\d{1,2})", date_text)
    if not m:
        return None
    year_str, month_str, day_str = m.groups()
    year = int(year_str) if year_str else today.year
    try:
        candidate = date(year, int(month_str), int(day_str))
    except ValueError:
        return None
    if not year_str and candidate > today:
        candidate = date(year - 1, int(month_str), int(day_str))
    return candidate


def parse_all_units_table(html: str):
    """?kishu=allページの「全台データ一覧」テーブル(機種・台番・差枚・G数・出率)をパースする"""
    soup = BeautifulSoup(html, "html.parser")
    rows_out = []

    table = None
    for t in soup.select(".table_wrap table"):
        header_text = t.get_text()
        if "機種" in header_text and "台番" in header_text:
            table = t
            break
    if table is None:
        return rows_out

    for tr in table.select("tr"):
        cells = tr.find_all("td")
        if len(cells) < 5:
            continue

        machine_name = cells[0].get_text(strip=True)
        unit_number_text = cells[1].get_text(strip=True)
        if not machine_name or not unit_number_text.isdigit():
            continue
        diff_text = cells[2].get_text(strip=True).replace(",", "")
        games_text = cells[3].get_text(strip=True).replace(",", "")

        try:
            diff = int(diff_text) if diff_text not in ("", "-") else None
        except ValueError:
            diff = None
        try:
            games = int(games_text) if games_text not in ("", "-") else None
        except ValueError:
            games = None
        out_rate_text = cells[4].get_text(strip=True).replace(",", "").replace("%", "")
        try:
            site_out_rate = float(out_rate_text) if out_rate_text not in ("", "-") else None
        except ValueError:
            site_out_rate = None

        rows_out.append({
            "machine_name": machine_name,
            "unit_number": int(unit_number_text),
            "diff": diff,
            "games": games,
            "site_out_rate": site_out_rate,
        })

    return rows_out


def process_hall(hall_name: str, state: dict, today: date):
    if state.get("status") in ("done", "not_found"):
        return

    hall_start = time.time()

    def hall_time_left():
        return HALL_TIME_BUDGET_SECONDS - (time.time() - hall_start)

    oldest_processed = state.get("oldest_processed_date")
    oldest_processed_date = date.fromisoformat(oldest_processed) if oldest_processed else None
    days_done = state.get("days_done", 0)

    pairs = get_date_url_list(hall_name)
    if pairs is False:
        # 一時的な取得失敗の疑い(レート制限など)。not_foundにはせず、
        # 状態を変えずに次回の実行で再試行する。
        print(f"  ! {hall_name}: タグページの取得が一時的に失敗。次回再試行します")
        return
    if pairs is None or not pairs:
        print(f"  ! {hall_name}: タグページ/一覧が見つかりませんでした")
        state["status"] = "not_found"
        return

    # まだ処理していない(oldest_processed_dateより古い)日付だけ残す
    dated_pairs = []
    for date_text, href in pairs:
        d = parse_date_from_label(date_text, today)
        if d is None:
            continue
        if oldest_processed_date is not None and d >= oldest_processed_date:
            continue
        dated_pairs.append((d, href))
    dated_pairs.sort(key=lambda x: x[0], reverse=True)  # 新しい順

    if not dated_pairs:
        # 一覧の中に「まだ処理していない、これより古い日」が無かった
        # = この一覧ページで遡れる範囲を使い切った
        state["status"] = "done"
        print(f"  [{hall_name}] 一覧を使い切ったため終了({days_done}日分取得)")
        return

    for d, href in dated_pairs:
        if days_done >= DAYS_BACK:
            break
        if backfill_time_left() <= 0 or hall_time_left() <= 0:
            break

        full_url = href if href.startswith("http") else f"https://min-repo.com{href}"
        print(f"  [{hall_name}] [{days_done + 1}/{DAYS_BACK}] {d} {full_url}")

        try:
            resp = fetch(full_url)
            if len(resp.text) < 2000:
                print(f"    ! ベースページが異常に短い、この日はスキップして続行")
                continue
            all_url = f"{full_url.split('?')[0]}?kishu=all"
            all_resp = fetch(all_url, referer=full_url)
            if len(all_resp.text) < 2000:
                print(f"    ! 全台データが異常に短い、この日はスキップして続行")
                continue
            unit_rows = parse_all_units_table(all_resp.text)
            queue_unit_data(hall_name, d, unit_rows)
            print(f"    {len(unit_rows)}台分")
        except Exception as e:
            print(f"    ! 取得失敗: {e}、この日はスキップして続行")
            continue

        days_done += 1
        oldest_processed_date = d
        state["days_done"] = days_done
        state["oldest_processed_date"] = oldest_processed_date.isoformat()
        state["status"] = "in_progress"
        time.sleep(2 + random.random() * 2)

    if days_done >= DAYS_BACK:
        state["status"] = "done"
        print(f"  [{hall_name}] {DAYS_BACK}日分に到達したため終了")


SYNC_MIN_INTERVAL_HOURS = 3  # 前日分がまだ出ていない店を見に行く間隔


def sync_due(state: dict) -> bool:
    """この店の一覧ページを今見に行く必要があるか。前日(日本時間)分まで取れていれば不要、
    まだなら前回の確認から SYNC_MIN_INTERVAL_HOURS 以上たっていれば見に行く。"""
    newest = state.get("newest_processed_date")
    if newest and date.fromisoformat(newest) >= jst_now().date() - timedelta(days=1):
        return False
    last = state.get("last_synced_at")
    if last:
        try:
            if datetime.utcnow() - datetime.fromisoformat(last) < timedelta(hours=SYNC_MIN_INTERVAL_HOURS):
                return False
        except ValueError:
            pass
    return True


def sync_hall(hall_name: str, state: dict, today: date):
    """バックフィル(oldest_processed_date基準の後ろ向き取得)が終わった/進行中の
    店舗について、一覧に新しく増えた日付(今日・昨日の結果など)がないか確認し、
    あれば取得する。

    process_hallのoldest_processed_date基準のループは「まだ遡っていない古い日」
    しか見ないため、一覧の新しい側(まさに今日時点の最新結果)は初回処理時に
    捉えた分より新しいものが増えても二度と見に行かれない。このnewest_processed_date
    基準のチェックをstatusに関係なく(not_found以外)毎回少しずつ回すことで、
    バックフィルが完了した後も含めて日次の新着データを継続的に追い続ける。
    """
    if state.get("status") == "not_found":
        return

    pairs = get_date_url_list(hall_name)
    if pairs is False or pairs is None:
        # 一時的な取得失敗、またはタグ不在の疑い。not_found化はprocess_hall側の
        # 責務のみとし、ここでは状態を変更せず次回に回す。
        return

    newest_processed = state.get("newest_processed_date")
    newest_processed_date = date.fromisoformat(newest_processed) if newest_processed else None

    new_pairs = []
    for date_text, href in pairs:
        d = parse_date_from_label(date_text, today)
        if d is None:
            continue
        if newest_processed_date is not None and d <= newest_processed_date:
            continue
        new_pairs.append((d, href))

    state["last_synced_at"] = datetime.utcnow().isoformat()
    # この店の最新の記事(台ごとのBB/RBを取る scrape_unit_bonus_history.py が使う。一覧ページを二重に取らないため)
    dated = [(parse_date_from_label(t, today), h) for t, h in pairs]
    dated = [(d, h) for d, h in dated if d]
    if dated:
        d, h = max(dated)
        state["latest_article"] = {"date": d.isoformat(), "url": h if h.startswith("http") else f"https://min-repo.com{h}"}

    if not new_pairs:
        return
    new_pairs.sort(key=lambda x: x[0])  # 古い順に処理(新着を連続して正しく積む)

    hall_start = time.time()
    max_date_done = newest_processed_date
    for d, href in new_pairs:
        if time.time() - hall_start > SYNC_HALL_TIME_BUDGET_SECONDS:
            break
        if overall_time_left() <= 0:
            break

        full_url = href if href.startswith("http") else f"https://min-repo.com{href}"
        print(f"  [sync:{hall_name}] {d} {full_url}")

        try:
            resp = fetch(full_url)
            if len(resp.text) < 2000:
                print("    ! ベースページが異常に短い、この日はスキップして続行")
                continue
            all_url = f"{full_url.split('?')[0]}?kishu=all"
            all_resp = fetch(all_url, referer=full_url)
            if len(all_resp.text) < 2000:
                print("    ! 全台データが異常に短い、この日はスキップして続行")
                continue
            unit_rows = parse_all_units_table(all_resp.text)
            queue_unit_data(hall_name, d, unit_rows)
            print(f"    {len(unit_rows)}台分")
        except Exception as e:
            print(f"    ! 取得失敗: {e}、この日はスキップして続行")
            continue

        if max_date_done is None or d > max_date_done:
            max_date_done = d
        time.sleep(2 + random.random() * 2)

    if max_date_done is not None:
        state["newest_processed_date"] = max_date_done.isoformat()


def run():
    until = site_cooldown_until()
    if until:
        print(f"みんレポがエラーを返し続けたため {until:%m-%d %H:%M}UTC まで休止中。今回はアクセスしません")
        return
    today = date.today()
    halls = load_halls()
    progress = load_progress()

    try:
        print("=== フェーズ1: バックフィル(過去を遡る取得) ===")
        for hall_name in halls:
            if backfill_time_left() <= 0:
                break
            state = progress.setdefault(
                hall_name, {"status": "pending", "days_done": 0, "oldest_processed_date": None}
            )
            try:
                process_hall(hall_name, state, today)
            except Exception as e:
                print(f"! {hall_name} で失敗: {e}")

        print("=== フェーズ2: 日次シンク(直近データの巡回チェック) ===")
        # not_found以外の全店舗が対象。最後にシンクした時刻が古いものを優先することで、
        # 392店舗を何回かの実行に分けて公平に巡回する(全店舗doneになった後は
        # この巡回だけが毎日の新着データ取得を担う)。
        # 2026-11-28: 以前は毎回(10分おき)全店舗の一覧ページを見に行っていた(推定1日約2万回)。
        # 前日分まで取れている店はその日はもう見ない、まだの店も SYNC_MIN_INTERVAL_HOURS に1回だけ見る。
        sync_targets = [
            h for h in halls
            if progress.get(h, {}).get("status") in ("in_progress", "done") and sync_due(progress[h])
        ]
        sync_targets.sort(key=lambda h: progress[h].get("last_synced_at") or "")
        print(f"  確認が必要な店舗: {len(sync_targets)}(前日分まで取得済み・{SYNC_MIN_INTERVAL_HOURS}時間以内に確認済みの店は除外)")
        for hall_name in sync_targets:
            if overall_time_left() <= 0:
                break
            state = progress[hall_name]
            try:
                sync_hall(hall_name, state, today)
            except Exception as e:
                print(f"! [sync:{hall_name}] で失敗: {e}")
    except SiteUnavailable as e:
        print(f"! {e}")
    finally:
        # 時間切れ・例外のいずれでも、ここまでに取得できた分は必ず保存する
        print("=== 取得データをParquetへ保存 ===")
        flush_unit_data()
        save_progress(progress)

    done = sum(1 for s in progress.values() if s.get("status") == "done")
    not_found = sum(1 for s in progress.values() if s.get("status") == "not_found")
    print(
        f"\n=== 今回の実行終了: 完了{done}/{len(halls)}店舗 "
        f"(未検出{not_found}店舗) ==="
    )


if __name__ == "__main__":
    run()
