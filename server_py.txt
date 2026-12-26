"""
電子書借閱與比價小幫手 — 後端即時爬蟲與整合 API 伺服器 (FastAPI v2.1)
1. 併發查詢 5 大免費電子書借閱平台：
   - HyRead 公共圖書館免費入口（非商業書城）
   - udn 讀書館（官方 v4 JSON API）
   - 國資圖 NLPI（修正 camelCase 查詢參數 searchField=TI&searchInput=）
   - 華藝電子書 Airiti（SearchResult 端點）
   - 台灣雲端書庫（官方 1.00 JSON API）
2. 內建書名相關度比對（繁簡/異體字正規化），過濾無關模糊結果。
3. 誠實回報各平台連線狀態（ok / empty / blocked / error），不將防爬蟲阻擋誤判為無館藏。
4. 若 5 大免費平台皆無可借館藏（或使用者主動展開），併發查詢 7 大商業書城價格並排序。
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

app = FastAPI(title="電子書借閱與比價整合 API", version="2.1.0")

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
    "為": "為",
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
    0.0 表示不相關（應過濾，例如搜尋「黃仁勳傳」不應配對「黃仁宇的大歷史觀」）。
    """
    nq = _normalize_text(query)
    nt = _normalize_text(title)
    if not nq or not nt:
        return 0.0
    if nq == nt:
        return 1.0
    if nq in nt:
        # 完整包含搜尋詞（如「心流」在「心流：高手都在研究的最優體驗心理學」中）
        return 0.95
    # 檢查是否為英文/數字詞組
    en_tokens = [w for w in re.findall(r"[a-z0-9]+", query.lower()) if len(w) >= 2]
    if en_tokens and len(re.findall(r"[\u4e00-\u9fff]", nq)) == 0:
        hits = sum(1 for w in en_tokens if w in nt)
        ratio = hits / len(en_tokens)
        return round(0.8 * ratio, 3) if ratio >= 0.75 else 0.0

    # 中文查詢比對
    q_len = len(nq)
    if q_len <= 2:
        # 1~2 字書名必須連續完整出現，否則極易誤判
        return 0.0
    if q_len == 3:
        # 3 字書名至少前 2 字或後 2 字連續出現，且全部 3 字都出現
        if all(ch in nt for ch in nq) and (nq[:2] in nt or nq[1:] in nt):
            return 0.8
        return 0.0

    # 4 字以上書名（如「黃仁勳傳」、「原子習慣」）：
    # 檢查最長連續子字串長度
    best_contig = 0
    for i in range(q_len):
        for j in range(i + 2, q_len + 1):
            if nq[i:j] in nt and (j - i) > best_contig:
                best_contig = j - i
    # 允許省略尾字（如「傳」、「書」）但核心人名/主題（>= q_len - 1 或 >= 3 字）必須連續出現
    min_contig = max(3, q_len - 1) if q_len <= 5 else max(3, int(q_len * 0.65))
    if best_contig >= min_contig:
        return round(0.85 * (best_contig / q_len), 3)
    return 0.0


def _is_cloudflare_blocked(status_code: int, text: str) -> bool:
    if status_code in (403, 429, 503):
        low = (text or "")[:3000].lower()
        if any(k in low for k in ("cloudflare", "just a moment", "cf-browser-verification", "attention required", "access denied", "akamai")):
            return True
    return False


def _extract_price(text: str) -> int | None:
    """從字串中擷取台幣售價整數。"""
    if not text:
        return None
    cleaned = text.replace(",", "")
    # 優先找明確帶幣別或「元」的價格
    strict_matches = re.findall(r"(?:NT\$|TWD|\$|特價|優惠價|售價)\s*(\d{2,4})|(\d{2,4})\s*元", cleaned)
    for g1, g2 in strict_matches:
        val = int(g1 or g2)
        if 30 <= val <= 5000:
            return val
    # 次選純數字
    loose_matches = re.findall(r"\b(\d{2,4})\b", cleaned)
    for m in loose_matches:
        val = int(m)
        if 50 <= val <= 3000:
            return val
    return None


def _extract_json_ld_books(soup: BeautifulSoup) -> list[dict[str, Any]]:
    """從頁面中的 JSON-LD 結構化資料擷取書名與價格。"""
    found: list[dict[str, Any]] = []
    for script in soup.select("script[type='application/ld+json']"):
        raw = script.string or script.get_text()
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue
        nodes = data if isinstance(data, list) else [data]
        for node in nodes:
            if not isinstance(node, dict):
                continue
            if node.get("@type") == "ItemList" and isinstance(node.get("itemListElement"), list):
                for el in node["itemListElement"]:
                    item = el.get("item") if isinstance(el, dict) else None
                    if isinstance(item, dict):
                        found.append(item)
            elif node.get("name"):
                found.append(node)
    return found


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
        if _is_cloudflare_blocked(resp.status_code, resp.text):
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
                status = "available"
                status_text = "計次借閱（免排隊）"
            elif "預約" in parent_text:
                q_match = re.search(r"預約\s*(\d+)", parent_text)
                q_num = int(q_match.group(1)) if q_match else 0
                status = "queue"
                status_text = f"需預約排隊（{q_num} 人）" if q_num else "需預約排隊"
            elif "立即借閱" in parent_text or "可借" in parent_text:
                status = "available"
                status_text = "可立即借閱"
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
    """使用 udn 讀書館官方 v4 JSON API 查詢公共圖書館館藏與可借冊數。"""
    results: list[dict[str, Any]] = []
    diag: dict[str, Any] = {"status": "ok", "libraries": {}, "url": f"https://reading.udn.com/udnlib/tpml/booksearch?k={quote(book)}"}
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
            data = resp.json()
            # 靈活解析回傳結構
            rows = []
            if isinstance(data, list):
                rows = data
            elif isinstance(data, dict):
                for key in ("bookList", "list", "data", "items", "books", "result"):
                    val = data.get(key)
                    if isinstance(val, list):
                        rows = val
                        break
                    if isinstance(val, dict):
                        for subk in ("bookList", "list", "items", "books", "data"):
                            if isinstance(val.get(subk), list):
                                rows = val[subk]
                                break
                        if rows:
                            break
            matched: list[dict[str, Any]] = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                title = str(row.get("bookName") or row.get("title") or row.get("prodName") or row.get("name") or "").strip()
                score = _relevance_score(book, title)
                if score <= 0:
                    continue
                prod_id = row.get("prodId") or row.get("bookId") or row.get("id") or row.get("itemId") or ""
                book_url = (
                    f"https://reading.udn.com/udnlib/{code}/bookdetail/{prod_id}"
                    if prod_id else f"https://reading.udn.com/udnlib/{code}/booksearch?k={quote(book)}"
                )
                # 嘗試讀取可借冊數
                avail = row.get("availableCount")
                if avail is None:
                    avail = row.get("canBorrowCount")
                if avail is None:
                    avail = row.get("available")
                total = row.get("totalCount") or row.get("copyCount") or row.get("quantity")
                if isinstance(avail, int) and isinstance(total, int) and total > 0:
                    if avail > 0:
                        status, status_text = "available", f"可借 {avail}/{total} 冊"
                    else:
                        status, status_text = "queue", f"已借完 0/{total}（可預約）"
                elif isinstance(avail, int):
                    if avail > 0:
                        status, status_text = "available", f"可立即借閱（餘 {avail} 冊）"
                    else:
                        status, status_text = "queue", "目前需預約排隊"
                else:
                    status, status_text = "available", "查有館藏（點擊前往借閱）"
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
            sample_keys = list(data.keys())[:6] if isinstance(data, dict) else ["list"]
            sample_item = str(rows[0])[:160] if rows else str(data)[:160]
            return matched[:3], {"http": 200, "status": "ok", "raw_count": len(rows), "matched": len(matched), "keys": sample_keys, "sample": sample_item}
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


async def search_nlpi(client: httpx.AsyncClient, book: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """使用國資圖正確 camelCase 參數 searchField=TI&searchInput= 查詢。"""
    url = f"https://ebook.nlpi.edu.tw/search?searchField=TI&searchInput={quote(book)}"
    items: list[dict[str, Any]] = []
    try:
        resp = await client.get(url, timeout=12.0)
        if _is_cloudflare_blocked(resp.status_code, resp.text):
            return [], {"status": "blocked", "http": resp.status_code, "url": url, "detail": "防爬蟲阻擋"}
        if resp.status_code != 200:
            return [], {"status": "error", "http": resp.status_code, "url": url}
        soup = BeautifulSoup(resp.text, "html.parser")
        seen = set()
        # 國資圖書目連結多為 /bookdetail/<id> 或 /book/<id>
        links = soup.select("a[href*='/bookdetail/'], a[href*='/book/'], .book-title a, h3 a, h4 a")
        for a in links:
            title = a.get_text(" ", strip=True)
            if not title or len(title) < 2 or title in seen:
                continue
            score = _relevance_score(book, title)
            if score <= 0:
                continue
            seen.add(title)
            href = a.get("href", "")
            book_url = href if href.startswith("http") else f"https://ebook.nlpi.edu.tw/{href.lstrip('/')}" if href else url
            parent = a.find_parent(["div", "li", "article", "tr"])
            pt = parent.get_text(" ", strip=True) if parent else ""
            status = "available"
            status_text = "國資圖有館藏（全國免費辦證）"
            if "預約" in pt and "可借" not in pt and "立即借閱" not in pt:
                status = "queue"
                status_text = "國資圖有館藏（目前需預約）"
            elif "立即借閱" in pt or "可借" in pt:
                status = "available"
                status_text = "國資圖可立即借閱"
            items.append({
                "platform": "國資圖",
                "library": "國立公共資訊圖書館",
                "title": title,
                "status": status,
                "status_text": status_text,
                "url": book_url,
                "_score": score,
            })
        items.sort(key=lambda x: x["_score"], reverse=True)
        page_title = soup.title.get_text(strip=True)[:60] if soup.title else ""
        sample_links = [a.get_text(" ", strip=True)[:30] for a in links[:4]]
        return items[:5], {"status": "ok", "http": 200, "count": len(items), "html_len": len(resp.text), "title": page_title, "links": len(links), "sample": sample_links, "url": url}
    except Exception as e:
        return [], {"status": "error", "url": url, "detail": str(e)[:80]}


async def search_airiti(client: httpx.AsyncClient, book: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """使用華藝電子書 Search/SearchResult 免登入端點查詢。"""
    url = f"https://www.airitibooks.com/Search/SearchResult?SearchField=All&Keyword={quote(book)}"
    items: list[dict[str, Any]] = []
    try:
        resp = await client.get(url, timeout=12.0)
        if _is_cloudflare_blocked(resp.status_code, resp.text):
            return [], {"status": "blocked", "http": resp.status_code, "url": url}
        if resp.status_code != 200:
            return [], {"status": "error", "http": resp.status_code, "url": url}
        soup = BeautifulSoup(resp.text, "html.parser")
        seen = set()
        # 避開隱藏的 noResultSet 範本，直接抓實際書目連結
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
            book_url = href if href.startswith("http") else f"https://www.airitibooks.com/{href.lstrip('/')}" if href else url
            items.append({
                "platform": "華藝電子書",
                "library": "iRead eBooks（公共／大專館）",
                "title": title,
                "status": "available",
                "status_text": "華藝有收錄（依合作館登入借閱）",
                "url": book_url,
                "_score": score,
            })
        items.sort(key=lambda x: x["_score"], reverse=True)
        page_title = soup.title.get_text(strip=True)[:60] if soup.title else ""
        sample_links = [a.get_text(" ", strip=True)[:30] for a in links[:4]]
        return items[:5], {"status": "ok", "http": 200, "count": len(items), "html_len": len(resp.text), "title": page_title, "links": len(links), "sample": sample_links, "url": url}
    except Exception as e:
        return [], {"status": "error", "url": url, "detail": str(e)[:80]}


async def search_ebookservice(client: httpx.AsyncClient, book: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """使用台灣雲端書庫官方 1.00 JSON API 查詢各縣市書庫。"""
    results: list[dict[str, Any]] = []
    diag: dict[str, Any] = {"status": "ok", "sites": {}, "url": f"https://www.ebookservice.tw/tpe/#search/{quote(book)}"}
    any_ok = False

    async def _query_site(code: str, info: dict[str, str]):
        api_url = f"https://www.ebookservice.tw/api/1.00/search/web/{code}/2/10/1?q={quote(book)}"
        try:
            resp = await client.get(api_url, headers=JSON_HEADERS, timeout=10.0)
            if resp.status_code != 200:
                return [], {"http": resp.status_code, "status": "error"}
            data = resp.json()
            rows = []
            if isinstance(data, list):
                rows = data
            elif isinstance(data, dict):
                for key in ("books", "data", "items", "list", "results", "records"):
                    val = data.get(key)
                    if isinstance(val, list):
                        rows = val
                        break
                    if isinstance(val, dict):
                        for subk in ("books", "items", "list", "data", "results"):
                            if isinstance(val.get(subk), list):
                                rows = val[subk]
                                break
                        if rows:
                            break
            matched: list[dict[str, Any]] = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                title = str(row.get("title") or row.get("name") or row.get("bookName") or "").strip()
                score = _relevance_score(book, title)
                if score <= 0:
                    continue
                book_id = row.get("id") or row.get("bookId") or row.get("uuid") or ""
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
            sample_keys = list(data.keys())[:6] if isinstance(data, dict) else ["list"]
            sample_item = str(rows[0])[:160] if rows else str(data)[:160]
            return matched[:2], {"http": 200, "status": "ok", "raw_count": len(rows), "matched": len(matched), "keys": sample_keys, "sample": sample_item}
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


# ============================================================
# 二、七大商業書城價格查詢（免費皆借不到時自動觸發）
# ============================================================

async def search_google_books(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.googleapis.com/books/v1/volumes?q={quote(book)}&country=TW&maxResults=10&printType=books"
    fallback_url = f"https://play.google.com/store/search?q={quote(book)}&c=books"
    try:
        resp = await client.get(url, headers=JSON_HEADERS, timeout=10.0)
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
                    "url": sale.get("buyLink") or vol.get("infoLink") or fallback_url,
                    "status": "ok",
                }
            return {"store": "Google Play 圖書", "title": book, "price": None, "note": "查無相符電子書報價", "url": fallback_url, "status": "empty"}
    except Exception:
        pass
    return {"store": "Google Play 圖書", "title": book, "price": None, "note": f"HTTP {resp.status_code}" if "resp" in locals() else "連線錯誤", "url": fallback_url, "status": "error"}


async def search_eslite(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    web_url = f"https://www.eslite.com/Search?keyword={quote(book + ' 電子書')}"
    for q_str in (f"{book} 電子書", book):
        api_url = f"https://athena.eslite.com/api/v2/search?q={quote(q_str)}&final_price=0,&sort=_weight_+desc&size=10&start=0"
        try:
            resp = await client.get(api_url, headers=JSON_HEADERS, timeout=10.0)
            if resp.status_code != 200:
                continue
            hits = resp.json().get("hits", {}).get("hit", [])
            best = None
            best_rank = -1.0
            for h in hits:
                fields = h.get("fields", {})
                name = str(fields.get("name") or "").strip()
                score = _relevance_score(book, name)
                if score <= 0:
                    continue
                is_ebook = 1 if ("電子書" in name or "ebook" in name.lower()) else 0
                price = fields.get("final_price") or fields.get("retail_price")
                rank = score + (0.3 if is_ebook else 0.0) + (0.1 if price else 0.0)
                if rank > best_rank:
                    best_rank = rank
                    best = (name, price, fields.get("eslite_sn", ""), is_ebook)
            if best:
                name, price, sn, is_ebook = best
                return {
                    "store": "誠品線上",
                    "title": name,
                    "price": int(round(float(price))) if price else None,
                    "note": "誠品電子書即時報價" if (price and is_ebook) else ("誠品線上報價（請確認是否為電子書版）" if price else "請點連結確認"),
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
        if _is_cloudflare_blocked(resp.status_code, resp.text):
            return {"store": "BookWalker", "title": book, "price": None, "note": "防爬蟲限制，請點擊查看", "url": url, "status": "blocked"}
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            cards = soup.select(".bwbookitem, .bookitem")
            best = None
            best_score = 0.0
            for card in cards[:15]:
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
                best = (
                    title,
                    price,
                    href if href.startswith("http") else f"https://www.bookwalker.com.tw/{href.lstrip('/')}" if href else url,
                )
            if best:
                title, price, book_url = best
                return {
                    "store": "BookWalker",
                    "title": title,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": book_url,
                    "status": "ok",
                }
            return {"store": "BookWalker", "title": book, "price": None, "note": "查無相符書名", "url": url, "status": "empty"}
    except Exception:
        pass
    return {"store": "BookWalker", "title": book, "price": None, "note": f"HTTP {resp.status_code}" if "resp" in locals() else "連線錯誤", "url": url, "status": "error"}


async def search_books_tw(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://search.books.com.tw/search/query/key/{quote(book)}/cat/EBA"
    try:
        resp = await client.get(url, timeout=10.0)
        if _is_cloudflare_blocked(resp.status_code, resp.text):
            return {"store": "博客來", "title": book, "price": None, "note": "防爬蟲限制，請點擊查看", "url": url, "status": "blocked"}
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            cards = soup.select(".table-td, .item, tbody tr, .box_1")
            best = None
            best_score = 0.0
            for card in cards[:20]:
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
                return {
                    "store": "博客來",
                    "title": title,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": book_url,
                    "status": "ok",
                }
            return {"store": "博客來", "title": book, "price": None, "note": "查無相符電子書", "url": url, "status": "empty"}
    except Exception:
        pass
    return {"store": "博客來", "title": book, "price": None, "note": f"HTTP {resp.status_code}" if "resp" in locals() else "連線錯誤", "url": url, "status": "error"}


async def search_readmoo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://readmoo.com/search/keyword?q={quote(book)}"
    try:
        resp = await client.get(url, timeout=10.0)
        if _is_cloudflare_blocked(resp.status_code, resp.text):
            return {"store": "Readmoo 讀墨", "title": book, "price": None, "note": "防爬蟲限制，請點擊查看", "url": url, "status": "blocked"}
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            best = None
            best_score = 0.0
            # 1) 嘗試 JSON-LD
            for node in _extract_json_ld_books(soup):
                title = str(node.get("name") or "").strip()
                score = _relevance_score(book, title)
                if score <= best_score:
                    continue
                offers = node.get("offers") or {}
                if isinstance(offers, list) and offers:
                    offers = offers[0]
                price = _extract_price(str(offers.get("price") or "")) if isinstance(offers, dict) else None
                best_score = score
                best = (title, price, node.get("url") or url)
            # 2) HTML 卡片解析
            if not best:
                for a in soup.select("a[href*='/book/']")[:30]:
                    title = (a.get("title") or a.get_text(" ", strip=True)).strip()
                    score = _relevance_score(book, title)
                    if score <= best_score:
                        continue
                    parent = a.find_parent(["div", "li", "article"])
                    pt = parent.get_text(" ", strip=True) if parent else ""
                    price = _extract_price(pt)
                    href = a.get("href", "")
                    book_url = href if href.startswith("http") else f"https://readmoo.com{href}"
                    best_score = score
                    best = (title, price, book_url)
            if best:
                title, price, book_url = best
                return {
                    "store": "Readmoo 讀墨",
                    "title": title,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": book_url,
                    "status": "ok",
                }
            return {"store": "Readmoo 讀墨", "title": book, "price": None, "note": "查無相符書名（或需瀏覽器載入）", "url": url, "status": "empty"}
    except Exception:
        pass
    return {"store": "Readmoo 讀墨", "title": book, "price": None, "note": f"HTTP {resp.status_code}" if "resp" in locals() else "連線錯誤", "url": url, "status": "error"}


async def search_kobo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.kobo.com/tw/zh/search?query={quote(book)}"
    try:
        resp = await client.get(url, timeout=10.0)
        if _is_cloudflare_blocked(resp.status_code, resp.text):
            return {"store": "樂天 Kobo", "title": book, "price": None, "note": "防爬蟲限制，請點擊查看", "url": url, "status": "blocked"}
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
                return {
                    "store": "樂天 Kobo",
                    "title": title,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": book_url,
                    "status": "ok",
                }
            return {"store": "樂天 Kobo", "title": book, "price": None, "note": "查無相符書名", "url": url, "status": "empty"}
    except Exception:
        pass
    return {"store": "樂天 Kobo", "title": book, "price": None, "note": f"HTTP {resp.status_code}" if "resp" in locals() else "連線錯誤", "url": url, "status": "error"}


async def search_momo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    web_url = f"https://www.momoshop.com.tw/search/searchShop.jsp?keyword={quote(book + ' 電子書')}"
    mobile_url = f"https://m.momoshop.com.tw/search.momo?searchKeyword={quote(book + ' 電子書')}"
    try:
        resp = await client.get(mobile_url, timeout=10.0)
        if _is_cloudflare_blocked(resp.status_code, resp.text):
            return {"store": "momo購物網", "title": book, "price": None, "note": "需瀏覽器驗證，請點擊查看", "url": web_url, "status": "blocked"}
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
                return {
                    "store": "momo購物網",
                    "title": title,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": book_url,
                    "status": "ok",
                }
            return {"store": "momo購物網", "title": book, "price": None, "note": "需瀏覽器載入，請點擊查看", "url": web_url, "status": "blocked"}
    except Exception:
        pass
    return {"store": "momo購物網", "title": book, "price": None, "note": "需瀏覽器驗證，請點擊查看", "url": web_url, "status": "blocked"}


# ============================================================
# 三、主整合端點與診斷端點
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
        # 1. 併發查詢五大免費平台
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
            hyread_items + udn_res[0] + nlpi_res[0] + airiti_res[0] + ebookservice_res[0]
        )

        borrowable_count = sum(1 for r in free_results if r["status"] in ("available", "queue"))
        fallback_triggered = (borrowable_count == 0)

        # 2. 免費皆借不到（或使用者要求比價）時，自動併發查詢七大商業書城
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
            "nlpi": nlpi_res[1],
            "airiti": airiti_res[1],
            "ebookservice": ebookservice_res[1],
            "hyread_first": hyread_raw[0][1] if hyread_raw else {},
        },
    }


@app.get("/api/debug")
async def debug_search(book: str = Query("心流")):
    """回傳各平台原始 HTTP 狀態、回傳鍵值與抓取筆數，供即時除錯驗證。"""
    async with httpx.AsyncClient(headers=HEADERS, follow_redirects=True) as client:
        hy = await search_hyread_library(client, "tpml", book)
        udn = await search_udn(client, book)
        nlpi = await search_nlpi(client, book)
        airiti = await search_airiti(client, book)
        ebs = await search_ebookservice(client, book)
        stores = await asyncio.gather(
            search_momo(client, book),
            search_eslite(client, book),
            search_kobo(client, book),
            search_google_books(client, book),
            search_books_tw(client, book),
            search_readmoo(client, book),
            search_bookwalker(client, book),
        )
    return {
        "book": book,
        "free": {
            "hyread_tpml": {"count": len(hy[0]), "diag": hy[1], "sample": _strip_internal(hy[0][:2])},
            "udn": {"count": len(udn[0]), "diag": udn[1], "sample": _strip_internal(udn[0][:2])},
            "nlpi": {"count": len(nlpi[0]), "diag": nlpi[1], "sample": _strip_internal(nlpi[0][:2])},
            "airiti": {"count": len(airiti[0]), "diag": airiti[1], "sample": _strip_internal(airiti[0][:2])},
            "ebookservice": {"count": len(ebs[0]), "diag": ebs[1], "sample": _strip_internal(ebs[0][:2])},
        },
        "stores": list(stores),
    }


@app.get("/api/health")
async def health():
    return {"status": "ok", "version": "2.1.0"}


# 靜態前端服務（同時支援根目錄 index.html 與 public/index.html）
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
