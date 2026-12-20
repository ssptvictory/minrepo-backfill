"""間隔の短時間テスト(2026-12-03、ユーザー依頼「一定間隔の試験は今すぐ試して結論を出して」)。

いつもの台ごとのBB/RBの取り方(記事ページ → 台ページ)を、全アクセス一定の間隔 TEST_INTERVAL 秒で、最大 TEST_MAX_REQUESTS 回だけ行う。
取ったBB/RBはいつも通り保存する(テストのためだけのアクセスにしない)。
- 断られたらすぐ止める: 最初に取るページ(記事)が別々に3つ続けて空、続けて取るページ(台)が別々に4つ続けて空、5xxが2回続く
  (本番の 6 / 12 / 5 より厳しくして、相手の負担を増やさない)。止まると本番と同じ15分の休止が書かれる
- 断られた場合は、何分で解けるかを1回ずつ試す(1, 2, 4, 8分後。合計15分)。解けたら休止を解除、解けなければ休止はそのまま
- 1日/1時間の上限は本番と共通。本番の「一定間隔の試験」の段は動かさない(MINREPO_PACING_OVERRIDE)
結果: data/pacing_quick_test.jsonl に1行(間隔・回数・空ページ・5xx・断られたのは何回目/何秒後・解けるまでの分)
"""
import json
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

INTERVAL = float(os.environ.get("TEST_INTERVAL", "1.0"))
MAX_REQ = int(os.environ.get("TEST_MAX_REQUESTS", "180"))
os.environ["MINREPO_PACING_OVERRIDE"] = str(INTERVAL)
os.environ.setdefault("UNIT_BONUS_TIME_BUDGET", "3000")

import backfill_minrepo_full as b  # noqa: E402
import scrape_unit_bonus_history as su  # noqa: E402

OUT = b.DATA_DIR / "pacing_quick_test.jsonl"
b.SITE_SHORT_LIMIT, b.FOLLOWUP_SHORT_LIMIT, b.SITE_ERROR_LIMIT = 3, 4, 2
su.HALL_PAUSE = 0.0           # 店と店の間・台と台の間の待ちは、すべて一定間隔(_pace)にそろえる
su.UNIT_REQUEST_DELAY = 0.0
log = []
_orig_get = b._get


def counted_get(url, headers):
    if len(log) >= MAX_REQ:
        raise b.BudgetExhausted(f"テストの回数({MAX_REQ}回)に達した")
    t0 = time.time()
    try:
        r = _orig_get(url, headers)
    except b.SiteUnavailable:
        raise
    except Exception as e:
        log.append({"t": t0, "k": b._page_kind(url), "st": None, "n": 0, "err": type(e).__name__})
        raise
    log.append({"t": t0, "k": b._page_kind(url), "st": r.status_code, "n": len(r.content)})
    return r


b._get = counted_get


def probe_recovery():
    """断られた後、1・2・4・8分後に1回ずつ記事ページを取り、何分で普通に返るようになるかを見る。"""
    arts = list(su.latest_articles().values())
    waited = 0
    for m in (1, 2, 4, 8):
        time.sleep(m * 60)
        waited += m
        url = random.choice(arts)[1]
        try:
            r = _orig_get(url, dict(b.HEADERS))
            ok = r.status_code < 500 and len(r.text) >= 2000
            if r.status_code < 500 and not ok and b._ensure_challenge_solved(r):
                r = _orig_get(url, dict(b.HEADERS))
                ok = r.status_code < 500 and len(r.text) >= 2000
        except b.BudgetExhausted:
            return None, "上限"
        except Exception as e:
            ok = False
        print(f"  {waited}分後の試し: {'通った' if ok else '空/エラー'}")
        if ok:
            st = b._cooldown_state()
            if st and not st.get("resolved", True):
                b._probe_resolved(st, url)
            return waited, "解けた"
    return None, "15分では解けず"


def main():
    started = time.time()
    st_before = b._cooldown_state()
    if b.site_cooldown_until():
        print("休止中なのでテストしない")
        return
    print(f"間隔 {INTERVAL}秒・最大 {MAX_REQ}回でテスト開始")
    try:
        su.run()
    except b.SiteUnavailable as e:
        print("止まった:", e)
    st_after = b._cooldown_state()
    refused = st_after.get("started") and st_after.get("started") != st_before.get("started")
    first_bad = next((i for i, x in enumerate(log) if (x["st"] or 0) >= 500 or x["n"] < 2000), None)
    rec = {"run": os.environ.get("GITHUB_RUN_ID"), "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "interval": INTERVAL, "max": MAX_REQ, "requests": len(log),
           "seconds": round(log[-1]["t"] - log[0]["t"]) if log else 0,
           "empty_article": sum(1 for x in log if x["k"] == "article" and x["n"] < 2000),
           "empty_unit": sum(1 for x in log if x["k"] == "unit" and x["n"] < 2000),
           "err5": sum(1 for x in log if (x["st"] or 0) >= 500),
           "first_bad_at": first_bad, "refused": bool(refused), "reason": st_after.get("reason") if refused else None}
    if refused:
        rec["refused_at_request"] = len(log)
        rec["refused_after_s"] = round(log[-1]["t"] - log[0]["t"]) if log else None
        rec["recovery_min"], rec["recovery"] = probe_recovery()
    with open(OUT, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print("結果:", json.dumps(rec, ensure_ascii=False))


if __name__ == "__main__":
    main()
