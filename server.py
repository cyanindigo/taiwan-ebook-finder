"""
電子書借閱與比價小幫手 — 後端即時爬蟲與整合 API 伺服器 (FastAPI)
參考 taiwanlibrarysearch.herokuapp.com 架構：
1. 接收前端查詢請求 GET /api/search?book=<書名>&libs=tpml,tphcc,ntledu,tycccgov,hchcc
2. 併發查詢 5 大免費電子書借閱平台（HyRead 各公共圖書館免費入口、udn 讀書館、國資圖、華藝電子書、台灣雲端書庫）
3. 若 5 大免費平台皆查無可借館藏（或前端指定 force_stores=true），自動併發查詢 7 大商業書城（momo、誠品、Kobo、Google Play 圖書、博客來、Readmoo、BookWalker）回傳價格比較。
"""

import asyncio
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

app = FastAPI(title="電子書借閱與比價整合 API", version="2.0.0")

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
        "Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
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
}


def _extract_price(text: str) -> int | None:
    """從字串中擷取台幣售價整數。"""
    if not text:
        return None
    cleaned = text.replace(",", "")
    matches = re.findall(r"(?:NT\$|TWD|\$|特價|優惠價)?\s*(\d{2,4})\s*(?:元)?", cleaned)
    for m in matches:
        val = int(m)
        if 30 <= val <= 5000:
            return val
    return None


# ============================================================
# 一、五大免費電子書借閱平台查詢
# ============================================================

async def search_hyread_library(
    client: httpx.AsyncClient, lib_code: str, book: str
) -> list[dict[str, Any]]:
    info = HYREAD_LIBRARIES.get(lib_code)
    if not info:
        return []
    url = f"{info['base']}/searchList.jsp?search_field=FullText&search_input={quote(book)}"
    items: list[dict[str, Any]] = []
    try:
        resp = await client.get(url, timeout=10.0)
        if resp.status_code != 200:
            return []
        soup = BeautifulSoup(resp.text, "lxml")
        cards = soup.select(".book-title-01, .book-list-item, .book_info")
        seen = set()
        for card in cards[:6]:
            a_tag = card.find("a") if card.name != "a" else card
            title = (a_tag.get_text(strip=True) if a_tag else card.get_text(strip=True))
            if not title or title in seen:
                continue
            seen.add(title)
            href = a_tag.get("href", "") if a_tag else ""
            book_url = href if href.startswith("http") else f"{info['base']}/{href.lstrip('/')}" if href else url
            parent_text = card.parent.get_text(" ", strip=True) if card.parent else ""
            status = "available"
            status_text = "有館藏（請登入確認可借冊數）"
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
            })
    except Exception:
        return []
    return items


async def search_udn(client: httpx.AsyncClient, book: str) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for code, info in UDN_LIBRARIES.items():
        url = f"https://reading.udn.com/udnlib/{code}/booksearch?k={quote(book)}"
        try:
            resp = await client.get(url, timeout=10.0)
            if resp.status_code != 200:
                continue
            soup = BeautifulSoup(resp.text, "lxml")
            for a in soup.select("a[href*='bookdetail'], .book_name a, .title a")[:4]:
                title = a.get_text(strip=True)
                if not title:
                    continue
                href = a.get("href", "")
                book_url = href if href.startswith("http") else f"https://reading.udn.com{href}"
                results.append({
                    "platform": "udn 讀書館",
                    "library": info["name"],
                    "title": title,
                    "status": "available",
                    "status_text": "查有館藏（點擊前往借閱）",
                    "url": book_url,
                })
        except Exception:
            continue
    return results


async def search_nlpi(client: httpx.AsyncClient, book: str) -> list[dict[str, Any]]:
    url = f"https://ebook.nlpi.edu.tw/search?search_field=TI&search_input={quote(book)}"
    items: list[dict[str, Any]] = []
    try:
        resp = await client.get(url, timeout=10.0)
        if resp.status_code != 200:
            return []
        soup = BeautifulSoup(resp.text, "lxml")
        for a in soup.select("a[href*='/bookdetail/'], .book-title a")[:5]:
            title = a.get_text(strip=True)
            if not title:
                continue
            href = a.get("href", "")
            book_url = href if href.startswith("http") else f"https://ebook.nlpi.edu.tw{href}"
            items.append({
                "platform": "國資圖",
                "library": "國立公共資訊圖書館",
                "title": title,
                "status": "available",
                "status_text": "國資圖有館藏（全國免費辦證）",
                "url": book_url,
            })
    except Exception:
        return []
    return items


async def search_airiti(client: httpx.AsyncClient, book: str) -> list[dict[str, Any]]:
    url = f"https://www.airitibooks.com/Search/Results?q={quote(book)}"
    items: list[dict[str, Any]] = []
    try:
        resp = await client.get(url, timeout=10.0)
        if resp.status_code != 200:
            return []
        soup = BeautifulSoup(resp.text, "lxml")
        for a in soup.select("a[href*='/Detail/Detail'], .bookName a, h3 a")[:5]:
            title = a.get_text(strip=True)
            if not title or len(title) < 2:
                continue
            href = a.get("href", "")
            book_url = href if href.startswith("http") else f"https://www.airitibooks.com{href}"
            items.append({
                "platform": "華藝電子書",
                "library": "iRead eBooks（公共／大專館）",
                "title": title,
                "status": "available",
                "status_text": "華藝有收錄（依合作館登入借閱）",
                "url": book_url,
            })
    except Exception:
        return []
    return items


async def search_ebookservice(client: httpx.AsyncClient, book: str) -> list[dict[str, Any]]:
    # 台灣雲端書庫前端為 SPA，提供檢索入口並嘗試呼叫公開搜尋端點
    url = f"https://www.ebookservice.tw/#search/{quote(book)}"
    items: list[dict[str, Any]] = []
    try:
        api_url = f"https://api.ebookservice.tw/v1/books?keyword={quote(book)}&limit=5"
        resp = await client.get(api_url, timeout=8.0)
        if resp.status_code == 200:
            data = resp.json()
            rows = data.get("data") or data.get("books") or []
            for row in rows[:5]:
                title = row.get("title") or row.get("name")
                if not title:
                    continue
                items.append({
                    "platform": "台灣雲端書庫",
                    "library": "各縣市台灣雲端書庫",
                    "title": title,
                    "status": "available",
                    "status_text": "點數免費借閱（免排隊）",
                    "url": url,
                })
    except Exception:
        return []
    return items


# ============================================================
# 二、七大商業書城價格查詢（免費皆借不到時自動觸發）
# ============================================================

async def search_google_books(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.googleapis.com/books/v1/volumes?q={quote(book)}&country=TW&maxResults=3"
    fallback_url = f"https://play.google.com/store/search?q={quote(book)}&c=books"
    try:
        resp = await client.get(url, timeout=8.0)
        if resp.status_code == 200:
            items = resp.json().get("items") or []
            for it in items:
                sale = it.get("saleInfo", {})
                vol = it.get("volumeInfo", {})
                price_obj = sale.get("retailPrice") or sale.get("listPrice")
                if price_obj and price_obj.get("amount"):
                    return {
                        "store": "Google Play 圖書",
                        "title": vol.get("title", book),
                        "price": int(round(float(price_obj["amount"]))),
                        "note": "Google Books API 即時報價",
                        "url": sale.get("buyLink") or vol.get("infoLink") or fallback_url,
                    }
    except Exception:
        pass
    return {"store": "Google Play 圖書", "title": book, "price": None, "note": "查無公開台幣報價", "url": fallback_url}


async def search_kobo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.kobo.com/tw/zh/search?query={quote(book)}"
    try:
        resp = await client.get(url, timeout=10.0)
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "lxml")
            card = soup.select_one(".item-wrapper, .product-field")
            if card:
                t_el = card.select_one(".title a, h2 a")
                p_el = card.select_one(".price, .active-price")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else card.get_text(" ", strip=True))
                href = t_el.get("href", "") if t_el else ""
                return {
                    "store": "樂天 Kobo",
                    "title": t_el.get_text(strip=True) if t_el else book,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": href if href.startswith("http") else f"https://www.kobo.com{href}" if href else url,
                }
    except Exception:
        pass
    return {"store": "樂天 Kobo", "title": book, "price": None, "note": "無法自動擷取", "url": url}


async def search_readmoo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://readmoo.com/search/keyword?q={quote(book)}"
    try:
        resp = await client.get(url, timeout=10.0)
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "lxml")
            card = soup.select_one(".search-result-item, .rm-book-item, .book-item")
            if card:
                t_el = card.select_one(".title a, a[href*='/book/']")
                p_el = card.select_one(".price, .our-price, strong")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else card.get_text(" ", strip=True))
                href = t_el.get("href", "") if t_el else ""
                return {
                    "store": "Readmoo 讀墨",
                    "title": t_el.get_text(strip=True) if t_el else book,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": href if href.startswith("http") else f"https://readmoo.com{href}" if href else url,
                }
    except Exception:
        pass
    return {"store": "Readmoo 讀墨", "title": book, "price": None, "note": "無法自動擷取", "url": url}


async def search_books_tw(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://search.books.com.tw/search/query/key/{quote(book)}/cat/EBA"
    try:
        resp = await client.get(url, timeout=10.0)
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "lxml")
            card = soup.select_one(".table-td, .item")
            if card:
                t_el = card.select_one("h4 a, h3 a")
                p_el = card.select_one(".price strong, .price b")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else card.get_text(" ", strip=True))
                href = t_el.get("href", "") if t_el else ""
                if href.startswith("//"):
                    href = "https:" + href
                return {
                    "store": "博客來",
                    "title": t_el.get_text(strip=True) if t_el else book,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": href or url,
                }
    except Exception:
        pass
    return {"store": "博客來", "title": book, "price": None, "note": "無法自動擷取", "url": url}


async def search_bookwalker(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.bookwalker.com.tw/search?w={quote(book)}"
    try:
        resp = await client.get(url, timeout=10.0)
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "lxml")
            card = soup.select_one(".bwbookitem, .bookitem")
            if card:
                t_el = card.select_one(".bookname, a")
                p_el = card.select_one(".bookprice, .price")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else card.get_text(" ", strip=True))
                a_tag = card.find("a")
                href = a_tag.get("href", "") if a_tag else ""
                return {
                    "store": "BookWalker",
                    "title": t_el.get_text(strip=True) if t_el else book,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": href if href.startswith("http") else f"https://www.bookwalker.com.tw{href}" if href else url,
                }
    except Exception:
        pass
    return {"store": "BookWalker", "title": book, "price": None, "note": "無法自動擷取", "url": url}


async def search_eslite(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.eslite.com/Search?keyword={quote(book)}"
    api_url = f"https://athena.eslite.com/api/v2/search?q={quote(book)}&final_price=0,&sort=_weight_+desc&size=3&start=0"
    try:
        resp = await client.get(api_url, timeout=10.0)
        if resp.status_code == 200:
            hits = resp.json().get("hits", {}).get("hit", [])
            for h in hits:
                fields = h.get("fields", {})
                name = fields.get("name", "")
                if "電子書" in name or True:
                    price = fields.get("final_price") or fields.get("retail_price")
                    eslite_sn = fields.get("eslite_sn", "")
                    return {
                        "store": "誠品線上",
                        "title": name or book,
                        "price": int(price) if price else None,
                        "note": "誠品 API 即時報價" if price else "請點連結確認",
                        "url": f"https://www.eslite.com/product/{eslite_sn}" if eslite_sn else url,
                    }
    except Exception:
        pass
    return {"store": "誠品線上", "title": book, "price": None, "note": "無法自動擷取", "url": url}


async def search_momo(client: httpx.AsyncClient, book: str) -> dict[str, Any]:
    url = f"https://www.momoshop.com.tw/search/searchShop.jsp?keyword={quote(book + ' 電子書')}"
    try:
        resp = await client.get(url, timeout=10.0)
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "lxml")
            card = soup.select_one(".listArea li, .prdListArea li")
            if card:
                t_el = card.select_one(".prdName")
                p_el = card.select_one(".price b, .price")
                price = _extract_price(p_el.get_text(" ", strip=True) if p_el else "")
                return {
                    "store": "momo購物網",
                    "title": t_el.get_text(strip=True) if t_el else book,
                    "price": price,
                    "note": "即時抓取" if price else "請點連結確認售價",
                    "url": url,
                }
    except Exception:
        pass
    return {"store": "momo購物網", "title": book, "price": None, "note": "momo 需瀏覽器驗證", "url": url}


# ============================================================
# 三、主整合端點
# ============================================================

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
        hyread_tasks = [search_hyread_library(client, code, book) for code in selected_libs]
        other_free_tasks = [
            search_udn(client, book),
            search_nlpi(client, book),
            search_airiti(client, book),
            search_ebookservice(client, book),
        ]
        free_batches = await asyncio.gather(*hyread_tasks, *other_free_tasks)
        free_results = [item for batch in free_batches for item in batch]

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
        "free_results": free_results,
        "free_found": borrowable_count > 0,
        "fallback_triggered": fallback_triggered,
        "store_results": store_results,
    }


@app.get("/api/health")
async def health():
    return {"status": "ok"}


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
