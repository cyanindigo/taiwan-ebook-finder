"""
電子書借閱與比價小幫手 — 後端即時爬蟲與整合 API 伺服器 (FastAPI v2.2)
1. 併發查詢 5 大免費電子書借閱平台：
   - udn 讀書館（官方 v4 JSON API：data.products）
   - 台灣雲端書庫（官方 1.00 CloudSearch JSON API：payload.hits.hit）
   - 國資圖 NLPI（API + HTML 雙重解析）
   - 華藝電子書 Airiti（SearchResult 端點）
   - HyRead 公共圖書館免費入口（非商業書城；若受 Cloudflare 防護則誠實回報並附免費館別直連）
2. 內建書名相關度比對（繁簡/異體字正規化），嚴格過濾無關模糊結果。
3. 若 5 大免費平台皆無可借館藏（或使用者勾選同時比價），併發查詢 7 大商業書城價格並排序。
"""

import asyncio
import json
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
from bs4 import BeautifulSoup
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

app = FastAPI(title="電子書借閱與比價整合 API", version="2.2.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
}

JSON_HEADERS = {
    **HEADERS,
    "Accept": "application/json, text/plain, */*",
}

# 已驗證之台灣公共圖書館 HyRead 免費借閱入口（非 ebook.hyread.com.tw 商業書城）
HYREAD_LIBRARIES = {
    "tpml": {"name": "臺北市立圖書館", "base": "https://tpml.ebook.hyread.com.tw"},
    "tphcc": {"name": "新北市立圖書館", "base": "https://tphcc.ebook.hyread.com.tw"},
    "ntledu": {"name": "國立臺灣圖書館", "base": "https://ntledu.ebook.hyread.com.tw"},
    "tycccgov": {"name": "桃園市立圖書館", "base": "https://tycccgov.ebook.hyread.com.tw"},
    "hchcc": {"name": "新竹縣公共圖書館", "base": "https://hchcc.ebook.hyread.com.tw"},
}

UDN_LIBRARIES = {
    "tpml": {"name": "臺北市立圖書館 (udn)", "code": "tpml"},
    "ntl": {"name": "國立臺灣圖書館 (udn)", "code": "ntl"},
    "taichung": {"name": "臺中市立圖書館 (udn)", "code": "taichung"},
    "ksml": {"name": "高雄市立圖書館 (udn)", "code": "ksml"},
    "tnml": {"name": "臺南市立圖書館 (udn)", "code": "tnml"},
}

EBOOKSERVICE_SITES = {
    "tpe": {"name": "臺北市台灣雲端書庫", "site": "tpe"},
    "ntc": {"name": "新北市台灣雲端書庫", "site": "ntc"},
    "tc": {"name": "臺中市台灣雲端書庫", "site": "tc"},
    "ks": {"name": "高雄市台灣雲端書庫", "site": "ks"},
}

_VARIANT_MAP = str.maketrans({
    "臺": "台",
    "裏": "裡",
    "著": "着",
    "啟": "啓",
    "群": "羣",
})


def _normalize_text(text: str) -> str:
    """正規化書名以進行精準比對（移除標點、空白、括號與異體字差異）。"""
    if not text:
        return ""
    s = text.lower().translate(_VARIANT_MAP)
    s = re.sub(r"[\s《》「」『』【】\[\]()（）:：;；,，.。、!！?？\-—–・·/\\\'\"+]+", "", s)
    return s


def _relevance_score(query: str, title: str) -> float:
    """
    計算搜尋詞與回傳書名的相關度分數 (0.0 ~ 1.0)。
    0.0 表示不相關（例如搜尋「黃仁勳傳」不應配對「黃仁宇的大歷史觀」）。
    """
    nq = _normalize_text(query)
    nt = _normalize_text(title)
    if not nq or not nt:
        return 0.0
    if nq == nt:
        return 1.0
    if nq in nt:
        return 0.95

    en_tokens = [w for w in re.findall(r"[a-z0-9]+", query.lower()) if len(w) >= 2]
    if en_tokens and len(re.findall(r"[\u4e00-\u9fff]", nq)) == 0:
        hits = sum(1 for w in en_tokens if w in nt)
        ratio = hits / len(en_tokens)
        return round(0.8 * ratio, 3) if ratio >= 0.75 else 0.0

    q_len = len(nq)
    if q_len <= 2:
        return 0.0
    if q_len == 3:
        if all(ch in nt for ch in nq) and (nq[:2] in nt or nq[1:] in nt):
            return 0.8
        return 0.0

    best_contig = 0
    for i in range(q_len):
        for j in range(i + 2, q_len + 1):
            if nq[i:j] in nt and (j - i) > best_contig:
                best_contig = j - i
    min_contig = max(3, q_len - 1) if q_len <= 5 else max(3, int(q_len * 0.65))
    if best_contig >= min_contig:
        return round(0.85 * (best_contig / q_len), 3)
    return 0.0


def _first_str(obj: dict[str, Any], keys: tuple[str, ...]) -> str:
    """從字典中依優先順序讀取字串欄位（相容 CloudSearch list[str] 格式）。"""
    for k in keys:
        val = obj.get(k)
        if isinstance(val, list) and val:
            val = val[0]
        if isinstance(val, str) and val.strip():
            return val.strip()
    return ""


def _is_bot_blocked(status_code: int, text: str) -> bool:
    if status_code in (403, 429, 503):
        return True
    if status_code == 202 and len(text or "") < 12000:
        return True
    low = (text or "")[:3000].lower()
    return any(k in low for k in (
        "cloudflare", "just a moment", "cf-browser-verification",
        "attention required", "access denied", "awswaf", "challenge-platform"
    ))


def _extract_price(text: str) -> int | None:
    if not text:
        return None
    cleaned = text.replace(",", "")
    strict_matches = re.findall(r"(?:NT\$|TWD|\$|特價|優惠價|售價)\s*(\d{2,4})|(\d{2,4})\s*元", cleaned)
    for g1, g2 in strict_matches:
        val = int(g1 or g2)
        if 30 <= val <= 5000:
            return val
    loose_matches = re.findall(r"\b(\d{2,4})\b", cleaned)
    for m in loose_matches:
        val = int(m)
        if 50 <= val <= 3000:
            return val
    return None


# ============================================================
# 一、五大免費電子書借閱平台查詢
# ============================================================

async def search_hyread_library(
    client: httpx.AsyncClient, lib_code: str, book: str
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    info = HYREAD_LIBRARIES.get(lib_code)
    if not info:
        return [], {"status": "error", "detail": "未知館別"}
    url = f"{info['base']}/searchList.jsp?search_field=FullText&search_input={quote(book)}"
    items: list[dict[str, Any]] = []
    try:
        resp = await client.get(url, timeout=10.0)
        if _is_bot_blocked(resp.status_code, resp.text):
            return [], {"status": "blocked", "http": resp.status_code, "url": url, "detail": "Cloudflare 防護"}
        if resp.status_code != 200:
            return [], {"status": "error", "http": resp.status_code, "url": url, "detail": f"HTTP {resp.status_code}"}
        soup = BeautifulSoup(resp.text, "html.parser")
        candidates = soup.select(".book-title-01 a, .book-title a, a[href*='bookDetail.jsp']")
        seen = set()
        for a_tag in candidates[:20]:
            title = a_tag.get_text(strip=True)
            if not title or title in seen:
                continue
            score = _relevance_score(book, title)
            if score <= 0:
                continue
            seen.add(title)
            href = a_tag.get("href", "")
            book_url = href if href.startswith("http") else f"{info['base']}/{href.lstrip('/')}" if href else url
            parent = a_tag.find_parent(["div", "li", "tr"])
            parent_text = parent.get_text(" ", strip=True) if parent else ""
            status = "available"
            status_text = "有館藏（點擊確認可借冊數）"
            if "計次" in parent_text:
                status, status_text = "available", "計次借閱（免排隊）"
            elif "預約" in parent_text:
                q_match = re.search(r"預約\s*(\d+)", parent_text)
                q_num = int(q_match.group(1)) if q_match else 0
                status = "queue"
                status_text = f"需預約排隊（{q_num} 人）" if q_num else "需預約排隊"
            elif "立即借閱" in parent_text or "可借" in parent_text:
                status, status_text = "available", "可立即借閱"
            items.append({
                "platform": "HyRead",
                "library": info["name"],
                "title": title,
                "status": status,
                "status_text": status_text,
                "url": book_url,
                "_score": score,
            })
        items.sort(key=lambda x: x["_score"], reverse=True)
        return items[:4], {"status": "ok", "http": 200, "count": len(items), "url": url}
    except Exception as e:
        return [], {"status": "error", "url": url, "detail": str(e)[:80]}


async def search_udn(client: httpx.AsyncClient, book: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """使用 udn 讀書館官方 v4 JSON API（data.products）查詢公共圖書館館藏與可借冊數。"""
    results: list[dict[str, Any]] = []
    diag: dict[str, Any] = {
        "status": "ok",
        "libraries": {},
        "url": f"https://reading.udn.com/udnlib/tpml/booksearch?k={quote(book)}",
    }
    any_ok = False

    async def _query_one(code: str, info: dict[str, str]):
        api_url = (
            f"https://reading.udn.com/udnLibService/libraryProduct/v4/searchBookData/{code}"
            f"?kw={quote(book)}&opt=0&page=1&amount=10"
        )
        try:
            resp = await client.get(api_url, headers=JSON_HEADERS, timeout=10.0)
            if resp.status_code != 200:
                return [], {"http": resp.status_code, "status": "error"}
            payload = resp.json()
            data_obj = payload.get("data") if isinstance(payload, dict) else {}
            rows = data_obj.get("products") if isinstance(data_obj, dict) else []
            if not isinstance(rows, list):
                rows = []

            matched: list[dict[str, Any]] = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                title = _first_str(row, ("chName", "bookName", "title", "prodName", "name", "enName"))
                if not title:
                    # 備援：挑第一個含中文的字串值
                    for v in row.values():
                        if isinstance(v, str) and len(v) >= 2 and re.search(r"[\u4e00-\u9fff]", v):
                            title = v.strip()
                            break
                score = _relevance_score(book, title)
                if score <= 0:
                    continue
                iid = row.get("iid") or row.get("fid") or row.get("prodId") or row.get("id") or ""
                book_url = (
                    f"https://reading.udn.com/udnlib/{code}/bookdetail/{iid}"
                    if iid else f"https://reading.udn.com/udnlib/{code}/booksearch?k={quote(book)}"
                )
                # 解析可借狀態
                can_borrow = row.get("canBorrow")
                avail = row.get("availableCount") if row.get("availableCount") is not None else row.get("borrowableCount")
                total = row.get("totalCount") or row.get("copyCount") or row.get("ownCount")
                if isinstance(avail, int) and isinstance(total, int) and total > 0:
                    if avail > 0:
                        status, status_text = "available", f"可借 {avail}/{total} 冊"
                    else:
                        status, status_text = "queue", f"已借完 0/{total}（可預約）"
                elif can_borrow is False:
                    status, status_text = "queue", "目前外借中（可預約）"
                else:
                    status, status_text = "available", "有館藏（點擊前往借閱）"
                matched.append({
                    "platform": "udn 讀書館",
                    "library": info["name"],
                    "title": title,
                    "status": status,
                    "status_text": status_text,
                    "url": book_url,
                    "_score": score,
                })
            matched.sort(key=lambda x: x["_score"], reverse=True)
            sample_keys = list(rows[0].keys())[:10] if rows and isinstance(rows[0], dict) else []
            return matched[:3], {
                "http": 200,
                "status": "ok",
                "raw_count": len(rows),
                "matched": len(matched),
                "item_keys": sample_keys,
            }
        except Exception as e:
            return [], {"status": "error", "detail": str(e)[:80]}

    batches = await asyncio.gather(*[_query_one(c, i) for c, i in UDN_LIBRARIES.items()])
    for (code, _), (items, d) in zip(UDN_LIBRARIES.items(), batches):
        diag["libraries"][code] = d
        if d.get("status") == "ok":
            any_ok = True
        results.extend(items)
    if not any_ok:
        diag["status"] = "error"
    return results, diag


async def search_ebookservice(client: httpx.AsyncClient, book: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """使用台灣雲端書庫官方 1.00 CloudSearch JSON API（payload.hits.hit）查詢各縣市書庫。"""
    results: list[dict[str, Any]] = []
    diag: dict[str, Any] = {
        "status": "ok",
        "sites": {},
        "url": f"https://www.ebookservice.tw/tpe/#search/{quote(book)}",
    }
    any_ok = False

    async def _query_site(code: str, info: dict[str, str]):
        api_url = f"https://www.ebookservice.tw/api/1.00/search/web/{code}/2/12/1?q={quote(book)}"
        try:
            resp = await client.get(api_url, headers=JSON_HEADERS, timeout=10.0)
            if resp.status_code != 200:
                return [], {"http": resp.status_code, "status": "error"}
            data = resp.json()
            hits_obj = (data.get("payload") or {}).get("hits") or {}
            rows = hits_obj.get("hit") or []
            if not isinstance(rows, list):
                rows = []

            matched: list[dict[str, Any]] = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                fields = row.get("fields") if isinstance(row.get("fields"), dict) else row
                title = _first_str(fields, ("title", "book_name", "name", "bookName", "b_title", "subject"))
                if not title:
                    for v in fields.values():
                        cand = v[0] if (isinstance(v, list) and v) else v
                        if isinstance(cand, str) and len(cand) >= 2 and _relevance_score(book, cand) > 0:
                            title = cand.strip()
                            break
                score = _relevance_score(book, title)
                if score <= 0:
                    continue
                book_id = row.get("id") or _first_str(fields, ("id", "bookId", "uuid"))
                book_url = (
                    f"https://www.ebookservice.tw/{code}/book/{book_id}"
                    if book_id else f"https://www.ebookservice.tw/{code}/#search/{quote(book)}"
                )
                matched.append({
                    "platform": "台灣雲端書庫",
                    "library": info["name"],
                    "title": title,
                    "status": "available",
                    "status_text": "點數免費借閱（免排隊）",
                    "url": book_url,
                    "_score": score,
                })
            matched.sort(key=lambda x: x["_score"], reverse=True)
            sample_fields = list(rows[0].get("fields", {}).keys())[:8] if rows and isinstance(rows[0], dict) else []
            return matched[:2], {
                "http": 200,
                "status": "ok",
                "found": hits_obj.get("found", len(rows)),
                "matched": len(matched),
                "field_keys": sample_fields,
            }
        except Exception as e:
            return [], {"status": "error", "detail": str(e)[:80]}

    batches = await asyncio.gather(*[_query_site(c, i) for c, i in EBOOKSERVICE_SITES.items()])
    for (code, _), (items, d) in zip(EBOOKSERVICE_SITES.items(), batches):
        diag["sites"][code] = d
        if d.get("status") == "ok":
            any_ok = True
        results.extend(items)
    if not any_ok:
        diag["status"] = "error"
    return results, diag


async def search_nlpi(client: httpx.AsyncClient, book: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """使用國資圖正確 camelCase 參數 searchField=TI&searchInput= 查詢（支援 JSON API 與 HTML 內嵌資料）。"""
    web_url = f"https://ebook.nlpi.edu.tw/search?searchField=TI&searchInput={quote(book)}"
    items: list[dict[str, Any]] = []
    seen = set()

    # 1) 嘗試國資圖公開搜尋 API
    for api_url in (
        f"https://ebook.nlpi.edu.tw/api/search?searchField=TI&searchInput={quote(book)}",
        f"https://ebook.nlpi.edu.tw/api/books?searchField=TI&searchInput={quote(book)}",
    ):
        try:
            r = await client.get(api_url, headers=JSON_HEADERS, timeout=8.0)
            if r.status_code == 200 and "application/json" in r.headers.get("content-type", ""):
                data = r.json()
                rows = data if isinstance(data, list) else (data.get("data") or data.get("books") or data.get("items") or [])
                if isinstance(rows, list):
                    for row in rows:
                        if not isinstance(row, dict):
                            continue
                        title = _first_str(row, ("title", "bookName", "name", "bname"))
                        score = _relevance_score(book, title)
                        if score <= 0 or title in seen:
                            continue
                        seen.add(title)
                        bid = row.get("id") or row.get("bookId") or row.get("bid") or ""
                        book_url = f"https://ebook.nlpi.edu.tw/book/{bid}" if bid else web_url
                        items.append({
                            "platform": "國資圖",
                            "library": "國立公共資訊圖書館",
                            "title": title,
                            "status": "available",
                            "status_text": "國資圖有館藏（全國免費辦證）",
                            "url": book_url,
                            "_score": score,
                        })
                if items:
                    items.sort(key=lambda x: x["_score"], reverse=True)
                    return items[:5], {"status": "ok", "http": 200, "via": "api", "count": len(items), "url": web_url}
        except Exception:
            pass

    # 2) 解析 HTML（含內嵌 JSON / 連結）
    try:
        resp = await client.get(web_url, timeout=12.0)
        if _is_bot_blocked(resp.status_code, resp.text):
            return [], {"status": "blocked", "http": resp.status_code, "url": web_url}
        if resp.status_code != 200:
            return [], {"status": "error", "http": resp.status_code, "url": web_url}
        soup = BeautifulSoup(resp.text, "html.parser")
        for a in soup.select("a[href*='/book/'], a[href*='/bookdetail/'], .book-title a, h3 a, h4 a"):
            title = a.get_text(" ", strip=True)
            if not title or len(title) < 2 or title in seen:
                continue
            score = _relevance_score(book, title)
            if score <= 0:
                continue
            seen.add(title)
            href = a.get("href", "")
            book_url = href if href.startswith("http") else f"https://ebook.nlpi.edu.tw/{href.lstrip('/')}" if href else web_url
            items.append({
                "platform": "國資圖",
                "library": "國立公共資訊圖書館",
                "title": title,
                "status": "available",
                "status_text": "國資圖有館藏（全國免費辦證）",
                "url": book_url,
                "_score": score,
            })
        # 若為 SPA 頁面，從 HTML 檢查是否沒有內嵌書目，誠實標記為前端動態載入
        is_spa = len(items) == 0 and ("__nuxt__" in resp.text.lower() or "app.js" in resp.text.lower() or 'id="app"' in resp.text.lower() or 'id="root"' in resp.text.lower())
        items.sort(key=lambda x: x["_score"], reverse=True)
        return items[:5], {
            "status": "blocked" if is_spa else "ok",
            "http": 200,
            "count": len(items),
            "detail": "前端動態載入，請點擊直接查詢" if is_spa else "",
            "url": web_url,
        }
    except Exception as e:
        return [], {"status": "error", "url": web_url, "detail": str(e)[:80]}


async def search_airiti(client: httpx.AsyncClient, book: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """使用華藝電子書 Search/SearchResult 免登入端點查詢。"""
    items: list[dict[str, Any]] = []
    seen = set()
    used_url = f"https://www.airitibooks.com/Search/SearchResult?q={quote(book)}"
    for candidate_url in (
        f"https://www.airitibooks.com/Search/SearchResult?q={quote(book)}",
        f"https://www.airitibooks.com/Search/SearchResult?SearchWord={quote(book)}",
    ):
        try:
            resp = await client.get(candidate_url, timeout=12.0)
            if _is_bot_blocked(resp.status_code, resp.text):
                return [], {"status": "blocked", "http": resp.status_code, "url": candidate_url}
            if resp.status_code != 200:
                continue
            soup = BeautifulSoup(resp.text, "html.parser")
            links = soup.select("a[href*='/Detail/Detail'], a[href*='PublicationID='], .bookName a, .book_title a")
            for a in links:
                title = a.get_text(" ", strip=True)
                if not title or len(title) < 2 or title in seen:
                    continue
                score = _relevance_score(book, title)
                if score <= 0:
                    continue
                seen.add(title)
                href = a.get("href", "")
                book_url = href if href.startswith("http") else f"https://www.airitibooks.com/{href.lstrip('/')}" if href else candidate_url
                items.append({
                    "platform": "華藝電子書",
                    "library": "iRead eBooks（公共／大專館）",
                    "title": title,
                    "status": "available",
                    "status_text": "華藝有收錄（依合作館登入借閱）",
                    "url": book_url,
                    "_score": score,
                })
            if items:
                used_url = candidate_url
                break
        except Exception as e:
            return [], {"status": "error", "url": candidate_url, "detail": str(e)[:80]}
    items.sort(key=lambda x: x["_score"], reverse=True)
    return items[:5], {"status": "ok", "http": 200, "count": len(items), "url": used_url}


# ============================================================
# 二、七大商業書城價格查詢（免費皆借不到時自動觸發）
# ============================================================

async def search_google_books(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    """優先查 Google Books API；若雲端共用 IP 遇 429 限流，自動改抓 Google Play 圖書網頁搜尋結果。"""
    api_url = f"https://www.googleapis.com/books/v1/volumes?q={quote(book)}&country=TW&maxResults=10&printType=books"
    web_url = f"https://play.google.com/store/search?q={quote(book)}&c=books&hl=zh_TW&gl=TW"

    # 1) 嘗試 Google Books JSON API
    try:
        resp = await client.get(api_url, headers=JSON_HEADERS, timeout=8.0)
        if resp.status_code == 200:
            items = resp.json().get("items") or []
            best = None
            best_key = (-1.0, -1)
            for it in items:
                vol = it.get("volumeInfo", {})
                sale = it.get("saleInfo", {})
                title = vol.get("title", "")
                score = _relevance_score(book, title)
                if score <= 0:
                    continue
                price_obj = sale.get("retailPrice") or sale.get("listPrice")
                has_price = 1 if (price_obj and price_obj.get("amount")) else 0
                is_ebook = 1 if sale.get("isEbook") else 0
                key = (score + is_ebook * 0.1 + has_price * 0.2, has_price)
                if key > best_key:
                    best_key = key
                    best = (title, sale, vol, price_obj)
            if best:
                title, sale, vol, price_obj = best
                amt = int(round(float(price_obj["amount"]))) if (price_obj and price_obj.get("amount")) else None
                curr = price_obj.get("currencyCode", "TWD") if price_obj else "TWD"
                return {
                    "store": "Google Play 圖書",
                    "title": title,
                    "price": amt if curr == "TWD" else None,
                    "note": "Google Books API 即時報價" if (amt and curr == "TWD") else "查有書籍但無台幣公開售價",
                    "url": sale.get("buyLink") or vol.get("infoLink") or web_url,
                    "status": "ok",
                }
    except Exception:
        pass

    # 2) 備援：直接解析 Google Play Store 圖書搜尋頁面
    try:
        resp2 = await client.get(web_url, timeout=10.0)
        if resp2.status_code == 200:
            soup = BeautifulSoup(resp2.text, "html.parser")
            best = None
            best_score = 0.0
            for a in soup.select("a[href*='/store/books/details']")[:25]:
                text = a.get_text(" ", strip=True)
                score = _relevance_score(book, text)
                if score <= best_score:
                    continue
                price = _extract_price(text)
                if not price and a.parent:
                    price = _extract_price(a.parent.get_text(" ", strip=True))
                href = a.get("href", "")
                book_url = href if href.startswith("http") else f"https://play.google.com{href}"
                # 清理書名（去除尾端價格與評分）
                clean_title = re.split(r"\s+(?:NT\$|\$|TWD|\d\.\d)", text)[0].strip() or text[:40]
                best_score = score
                best = (clean_title, price, book_url)
            if best:
                title, price, book_url = best
                return {
                    "store": "Google Play 圖書",
                    "title": title,
                    "price": price,
                    "note": "Google Play 即時抓取" if price else "請點連結確認售價",
                    "url": book_url,
                    "status": "ok",
                }
            return {"store": "Google Play 圖書", "title": book, "price": None, "note": "查無相符電子書", "url": web_url, "status": "empty"}
    except Exception:
        pass
    return {"store": "Google Play 圖書", "title": book, "price": None, "note": "連線受限，請點擊查看", "url": web_url, "status": "blocked"}


async def search_eslite(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    """查詢誠品線上 Athena v2 API（相容 products 與 hits.hit 兩種回應結構）。"""
    web_url = f"https://www.eslite.com/Search?keyword={quote(book + ' 電子書')}"
    for q_str in (f"{book} 電子書", book):
        api_url = f"https://athena.eslite.com/api/v2/search?q={quote(q_str)}&final_price=0,&sort=_weight_+desc&size=15&start=0"
        try:
            resp = await client.get(api_url, headers=JSON_HEADERS, timeout=10.0)
            if resp.status_code != 200:
                continue
            data = resp.json()
            # 誠品 Athena v2 可能回傳 products[] 或 hits.hit[].fields
            raw_list = data.get("products") or data.get("hits", {}).get("hit", []) or []
            best = None
            best_rank = -1.0
            for item in raw_list:
                if not isinstance(item, dict):
                    continue
                fields = item.get("fields") if isinstance(item.get("fields"), dict) else item
                name = _first_str(fields, ("name", "title", "product_name"))
                score = _relevance_score(book, name)
                if score <= 0:
                    continue
                is_ebook = 1 if ("電子書" in name or "ebook" in name.lower() or fields.get("is_ebook")) else 0
                price = fields.get("final_price") or fields.get("price") or fields.get("retail_price")
                rank = score + (0.35 if is_ebook else 0.0) + (0.1 if price else 0.0)
                if rank > best_rank:
                    best_rank = rank
                    sn = fields.get("eslite_sn") or fields.get("guid") or fields.get("id") or ""
                    best = (name, price, sn, is_ebook)
            if best:
                name, price, sn, is_ebook = best
                return {
                    "store": "誠品線上",
                    "title": name,
                    "price": int(round(float(price))) if price else None,
                    "note": "誠品電子書即時報價" if (price and is_ebook) else ("誠品線上即時報價" if price else "請點連結確認"),
                    "url": f"https://www.eslite.com/product/{sn}" if sn else web_url,
                    "status": "ok",
                }
        except Exception:
            continue
    return {"store": "誠品線上", "title": book, "price": None, "note": "查無相符商品", "url": web_url, "status": "empty"}


async def search_bookwalker(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.bookwalker.com.tw/search?w={quote(book)}"
    try:
        resp = await client.get(url, timeout=10.0)
        if _is_bot_blocked(resp.status_code, resp.text):
            return {"store": "BookWalker", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": url, "status": "blocked"}
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            best = None
            best_score = 0.0
            for card in soup.select(".bwbookitem, .bookitem")[:15]:
                t_el = card.select_one(".bookname, h4, a[title]")
                title = (t_el.get("title") or t_el.get_text(strip=True)) if t_el else ""
                score = _relevance_score(book, title)
                if score <= best_score:
                    continue
                p_el = card.select_one(".bookprice, .price")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else card.get_text(" ", strip=True))
                a_tag = card.find("a", href=True)
                href = a_tag.get("href", "") if a_tag else ""
                best_score = score
                best = (title, price, href if href.startswith("http") else f"https://www.bookwalker.com.tw/{href.lstrip('/')}" if href else url)
            if best:
                title, price, book_url = best
                return {"store": "BookWalker", "title": title, "price": price, "note": "即時抓取" if price else "請點連結確認售價", "url": book_url, "status": "ok"}
            return {"store": "BookWalker", "title": book, "price": None, "note": "查無相符書名", "url": url, "status": "empty"}
    except Exception:
        pass
    return {"store": "BookWalker", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": url, "status": "blocked"}


async def search_books_tw(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://search.books.com.tw/search/query/key/{quote(book)}/cat/EBA"
    try:
        resp = await client.get(url, timeout=10.0)
        if _is_bot_blocked(resp.status_code, resp.text):
            return {"store": "博客來", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": url, "status": "blocked"}
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            best = None
            best_score = 0.0
            for card in soup.select(".table-td, .item, tbody tr, .box_1")[:20]:
                t_el = card.select_one("h4 a, h3 a, a[href*='/products/E']")
                if not t_el:
                    continue
                title = (t_el.get("title") or t_el.get_text(strip=True)).strip()
                score = _relevance_score(book, title)
                if score <= best_score:
                    continue
                p_el = card.select_one(".price strong b, .price b, .price strong, .price")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else card.get_text(" ", strip=True))
                href = t_el.get("href", "")
                if href.startswith("//"):
                    href = "https:" + href
                best_score = score
                best = (title, price, href or url)
            if best:
                title, price, book_url = best
                return {"store": "博客來", "title": title, "price": price, "note": "即時抓取" if price else "請點連結確認售價", "url": book_url, "status": "ok"}
            return {"store": "博客來", "title": book, "price": None, "note": "查無相符電子書", "url": url, "status": "empty"}
    except Exception:
        pass
    return {"store": "博客來", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": url, "status": "blocked"}


async def search_readmoo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://readmoo.com/search/keyword?q={quote(book)}"
    try:
        resp = await client.get(url, timeout=10.0)
        if _is_bot_blocked(resp.status_code, resp.text):
            return {"store": "Readmoo 讀墨", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": url, "status": "blocked"}
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            best = None
            best_score = 0.0
            for a in soup.select("a[href*='/book/']")[:30]:
                title = (a.get("title") or a.get_text(" ", strip=True)).strip()
                score = _relevance_score(book, title)
                if score <= best_score:
                    continue
                parent = a.find_parent(["div", "li", "article"])
                price = _extract_price(parent.get_text(" ", strip=True) if parent else "")
                href = a.get("href", "")
                book_url = href if href.startswith("http") else f"https://readmoo.com{href}"
                best_score = score
                best = (title, price, book_url)
            if best:
                title, price, book_url = best
                return {"store": "Readmoo 讀墨", "title": title, "price": price, "note": "即時抓取" if price else "請點連結確認售價", "url": book_url, "status": "ok"}
            return {"store": "Readmoo 讀墨", "title": book, "price": None, "note": "查無相符書名", "url": url, "status": "empty"}
    except Exception:
        pass
    return {"store": "Readmoo 讀墨", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": url, "status": "blocked"}


async def search_kobo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.kobo.com/tw/zh/search?query={quote(book)}"
    try:
        resp = await client.get(url, timeout=10.0)
        if _is_bot_blocked(resp.status_code, resp.text):
            return {"store": "樂天 Kobo", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": url, "status": "blocked"}
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            best = None
            best_score = 0.0
            for card in soup.select(".item-wrapper, .product-field, li.result-item")[:15]:
                t_el = card.select_one(".title a, h2 a, a.product-link")
                if not t_el:
                    continue
                title = t_el.get_text(" ", strip=True)
                score = _relevance_score(book, title)
                if score <= best_score:
                    continue
                p_el = card.select_one(".price, .active-price")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else card.get_text(" ", strip=True))
                href = t_el.get("href", "")
                book_url = href if href.startswith("http") else f"https://www.kobo.com{href}" if href else url
                best_score = score
                best = (title, price, book_url)
            if best:
                title, price, book_url = best
                return {"store": "樂天 Kobo", "title": title, "price": price, "note": "即時抓取" if price else "請點連結確認售價", "url": book_url, "status": "ok"}
            return {"store": "樂天 Kobo", "title": book, "price": None, "note": "查無相符書名", "url": url, "status": "empty"}
    except Exception:
        pass
    return {"store": "樂天 Kobo", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": url, "status": "blocked"}


async def search_momo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    web_url = f"https://www.momoshop.com.tw/search/searchShop.jsp?keyword={quote(book + ' 電子書')}"
    mobile_url = f"https://m.momoshop.com.tw/search.momo?searchKeyword={quote(book + ' 電子書')}"
    try:
        resp = await client.get(mobile_url, timeout=10.0)
        if _is_bot_blocked(resp.status_code, resp.text):
            return {"store": "momo購物網", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": web_url, "status": "blocked"}
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            best = None
            best_score = 0.0
            for card in soup.select(".goodsItemLi, .prdListArea li, .listArea li")[:15]:
                t_el = card.select_one(".prdName, h3")
                if not t_el:
                    continue
                title = t_el.get_text(" ", strip=True)
                score = _relevance_score(book, title)
                if score <= best_score:
                    continue
                p_el = card.select_one(".price b, .price, .money")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else card.get_text(" ", strip=True))
                a_tag = card.find("a", href=True)
                href = a_tag.get("href", "") if a_tag else ""
                book_url = href if href.startswith("http") else f"https://m.momoshop.com.tw{href}" if href else web_url
                best_score = score
                best = (title, price, book_url)
            if best:
                title, price, book_url = best
                return {"store": "momo購物網", "title": title, "price": price, "note": "即時抓取" if price else "請點連結確認售價", "url": book_url, "status": "ok"}
    except Exception:
        pass
    return {"store": "momo購物網", "title": book, "price": None, "note": "防爬蟲限制，點擊查看即時價", "url": web_url, "status": "blocked"}


# ============================================================
# 三、主整合端點
# ============================================================

def _strip_internal(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{k: v for k, v in it.items() if not k.startswith("_")} for it in items]


@app.get("/api/search")
async def unified_search(
    book: str = Query(..., min_length=1, description="欲查詢的書名或關鍵字"),
    libs: str = Query("tpml,tphcc,ntledu,tycccgov,hchcc", description="逗號分隔之 HyRead 館別代碼"),
    force_stores: bool = Query(False, description="是否強制一併查詢商業書城價格"),
):
    selected_libs = [c.strip() for c in libs.split(",") if c.strip() in HYREAD_LIBRARIES]
    if not selected_libs:
        selected_libs = list(HYREAD_LIBRARIES.keys())

    async with httpx.AsyncClient(headers=HEADERS, follow_redirects=True) as client:
        hyread_raw = await asyncio.gather(*[search_hyread_library(client, code, book) for code in selected_libs])
        udn_res, nlpi_res, airiti_res, ebookservice_res = await asyncio.gather(
            search_udn(client, book),
            search_nlpi(client, book),
            search_airiti(client, book),
            search_ebookservice(client, book),
        )

        hyread_items: list[dict[str, Any]] = []
        hyread_blocked = 0
        hyread_ok = 0
        for items, d in hyread_raw:
            hyread_items.extend(items)
            if d.get("status") == "blocked":
                hyread_blocked += 1
            elif d.get("status") == "ok":
                hyread_ok += 1

        first_lib_base = HYREAD_LIBRARIES[selected_libs[0]]["base"]
        hyread_search_url = f"{first_lib_base}/searchList.jsp?search_field=FullText&search_input={quote(book)}"
        hyread_status = (
            "ok" if hyread_items else (
                "blocked" if hyread_blocked == len(selected_libs) else (
                    "ok" if hyread_ok > 0 else "error"
                )
            )
        )

        platform_status = {
            "HyRead": {
                "status": hyread_status,
                "count": len(hyread_items),
                "note": "受 Cloudflare 防護限制，請點連結直接查詢" if hyread_status == "blocked" else "",
                "url": hyread_search_url,
            },
            "udn 讀書館": {
                "status": udn_res[1].get("status", "ok"),
                "count": len(udn_res[0]),
                "note": "",
                "url": udn_res[1].get("url", ""),
            },
            "國資圖": {
                "status": nlpi_res[1].get("status", "ok"),
                "count": len(nlpi_res[0]),
                "note": nlpi_res[1].get("detail", ""),
                "url": nlpi_res[1].get("url", ""),
            },
            "華藝電子書": {
                "status": airiti_res[1].get("status", "ok"),
                "count": len(airiti_res[0]),
                "note": airiti_res[1].get("detail", ""),
                "url": airiti_res[1].get("url", ""),
            },
            "台灣雲端書庫": {
                "status": ebookservice_res[1].get("status", "ok"),
                "count": len(ebookservice_res[0]),
                "note": "",
                "url": ebookservice_res[1].get("url", ""),
            },
        }

        free_results = _strip_internal(
            udn_res[0] + ebookservice_res[0] + hyread_items + nlpi_res[0] + airiti_res[0]
        )

        borrowable_count = sum(1 for r in free_results if r["status"] in ("available", "queue"))
        fallback_triggered = (borrowable_count == 0)

        store_results: list[dict[str, Any]] = []
        if fallback_triggered or force_stores:
            store_results = list(
                await asyncio.gather(
                    search_momo(client, book),
                    search_eslite(client, book),
                    search_kobo(client, book),
                    search_google_books(client, book),
                    search_books_tw(client, book),
                    search_readmoo(client, book),
                    search_bookwalker(client, book),
                )
            )
            store_results.sort(key=lambda x: x["price"] if isinstance(x.get("price"), int) else 999999)

    return {
        "query": book,
        "selected_libraries": selected_libs,
        "platform_status": platform_status,
        "free_results": free_results,
        "free_found": borrowable_count > 0,
        "fallback_triggered": fallback_triggered,
        "store_results": store_results,
        "diagnostics": {
            "udn": udn_res[1],
            "ebookservice": ebookservice_res[1],
            "nlpi": nlpi_res[1],
            "airiti": airiti_res[1],
            "hyread_first": hyread_raw[0][1] if hyread_raw else {},
        },
    }


@app.get("/api/health")
async def health():
    return {"status": "ok", "version": "2.2.0"}


BASE_DIR = Path(__file__).parent
PUBLIC_DIR = BASE_DIR / "public"
if PUBLIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(PUBLIC_DIR)), name="static")


@app.get("/")
async def serve_index():
    for candidate in (BASE_DIR / "index.html", PUBLIC_DIR / "index.html"):
        if candidate.exists():
            return FileResponse(str(candidate))
    return {"message": "API is running. Visit /api/search?book=心流"}


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run("server:app", host="0.0.0.0", port=port, reload=False)
