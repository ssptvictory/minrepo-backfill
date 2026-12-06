"""みんレポに店のページ(タグ)がある店の一覧を、サイトマップから1回だけ取る(2026-12-03)。

目的: 関東全域に広げる前に「みんレポで取れる店は全体の何割か」を知る(P-WORLDの店台帳と突き合わせる)。
みんレポはWordPressで、店ごとのタグページ(/tag/店名/)がある。サイトマップのタグ一覧には全店のタグが載っているはずなので、
店ごとにタグページを確かめる(1店1回)より、はるかに少ない回数(数回〜十数回)で済む。

- robots.txt を最初に読み、取るURLが許可されていない場合は何も取らずに終わる
- 全体の上限(1日/1時間)・休止中は取らない・アクセスの記録は backfill_minrepo_full の仕組みをそのまま使う
- 1回あたり最大 MAX_REQUESTS 回、間隔 DELAY 秒。結果があって30日以内なら何もしない
出力: data/minrepo_hall_tags.json {"fetched", "robots", "sitemaps", "tags": [{"name", "url", "lastmod"}]}
"""
import json
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse
from urllib.robotparser import RobotFileParser

import backfill_minrepo_full as b

OUT = b.DATA_DIR / "minrepo_hall_tags.json"
MAX_REQUESTS = 30
DELAY = 3.0
BASE = "https://min-repo.com"
_n = 0


def get(url):
    global _n
    if _n >= MAX_REQUESTS:
        raise RuntimeError("このスクリプトの回数上限に達した")
    if b.site_cooldown_until():
        raise b.SiteUnavailable("みんレポ休止中")
    b._hold_probe()  # 一時停止中なら試しの1回だけ(解除できなければ SiteUnavailable)
    if _n:
        time.sleep(DELAY)
    _n += 1
    resp = b._get(url, dict(b.HEADERS))
    b._note_status(resp, url)
    resp.encoding = resp.encoding or "utf-8"
    if b._ensure_challenge_solved(resp):
        time.sleep(DELAY)
        _n += 1
        resp = b._get(url, dict(b.HEADERS))
        b._note_status(resp, url)
    return resp


def main():
    if OUT.exists():
        try:
            t = datetime.fromisoformat(json.loads(OUT.read_text())["fetched"])
            if datetime.now(timezone.utc) - t < timedelta(days=30):
                print("店の一覧は30日以内に取得済み。何もしない")
                return
        except Exception:
            pass
    r = get(f"{BASE}/robots.txt")
    robots_txt = r.text if r.status_code == 200 else ""
    rp = RobotFileParser()
    rp.parse(robots_txt.splitlines())
    ua = b.HEADERS["User-Agent"]
    sitemaps = [l.split(":", 1)[1].strip() for l in robots_txt.splitlines() if l.lower().startswith("sitemap:")]
    candidates = sitemaps or [f"{BASE}/wp-sitemap.xml", f"{BASE}/sitemap.xml", f"{BASE}/sitemap_index.xml"]
    print("robots.txt:", r.status_code, len(robots_txt), "文字 / サイトマップ候補:", candidates)
    index_xml, index_url = None, None
    for u in candidates:
        if not rp.can_fetch(ua, u) or not rp.can_fetch("*", u):
            print("robots.txt で許可されていないので取らない:", u)
            continue
        x = get(u)
        if x.status_code == 200 and "<loc>" in x.text:
            index_xml, index_url = x.text, u
            break
        print("サイトマップではなかった:", u, x.status_code, len(x.text))
    result = {"fetched": datetime.now(timezone.utc).isoformat(), "robots": robots_txt[:3000], "sitemaps": [], "tags": []}
    if not index_xml:
        OUT.write_text(json.dumps(result, ensure_ascii=False, indent=0))
        print("サイトマップが見つからなかった")
        return
    locs = re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", index_xml)
    tag_maps = [l for l in locs if re.search(r"tag", l, re.I) and l.endswith(".xml")]
    if not tag_maps and any("/tag/" in l for l in locs):
        tag_maps = [index_url]      # 目次そのものにタグが並んでいる場合
    print("タグのサイトマップ:", len(tag_maps), tag_maps[:5])
    seen = {}
    for sm in tag_maps:
        if not (rp.can_fetch(ua, sm) and rp.can_fetch("*", sm)):
            print("robots.txt で許可されていないので取らない:", sm)
            continue
        x = index_xml if sm == index_url else get(sm).text
        result["sitemaps"].append(sm)
        for block in re.findall(r"<url>(.*?)</url>", x, re.S):
            loc = re.search(r"<loc>\s*([^<\s]+)\s*</loc>", block)
            if not loc or "/tag/" not in loc.group(1):
                continue
            lm = re.search(r"<lastmod>\s*([^<\s]+)\s*</lastmod>", block)
            name = unquote(urlparse(loc.group(1)).path.split("/tag/", 1)[1].strip("/"))
            seen[name] = {"name": name, "url": loc.group(1), "lastmod": lm.group(1) if lm else None}
    result["tags"] = sorted(seen.values(), key=lambda d: d["name"])
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=0))
    print(f"店のタグ {len(result['tags'])}件 → {OUT.name}(アクセス {_n}回)")


if __name__ == "__main__":
    try:
        main()
    except b.SiteUnavailable as e:
        print("中断:", e)
