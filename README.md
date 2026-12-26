# 台灣電子書借閱與比價整合搜尋系統

參考 `taiwanlibrarysearch.herokuapp.com` 架構打造的全端網站：
1. 輸入書名後，由後端伺服器併發查詢 **5 大免費電子書借閱平台**（HyRead 各縣市公共圖書館免費入口、udn 讀書館、國資圖、華藝電子書、台灣雲端書庫），直接將結果回傳於頁面。
2. 當 5 大免費平台皆借不到時，後端自動併發查詢 **7 大商業書城**（momo、誠品、Kobo、Google Play 圖書、博客來、Readmoo、BookWalker）並依售價由低到高排列。

## 為什麼需要後端（不能只靠 GitHub Pages）？
因為瀏覽器的 **CORS（跨來源資源共用）安全限制**，純靜態網頁無法從使用者的瀏覽器直接抓取其他 12 個網站的 HTML 內容。因此像 `taiwanlibrarysearch.herokuapp.com` 都是透過後端伺服器代為查詢，再把整理好的 JSON 結果回傳給前端顯示。

## 免費部署教學（Render.com，約 2 分鐘取得公開網址）
1. 在 GitHub 建立一個新的公開儲存庫（例如 `taiwan-ebook-finder`），將本壓縮檔解壓縮後的全部檔案上傳至儲存庫根目錄。
2. 前往 Render.com 使用 GitHub 帳號免費登入，點 **New +** → **Web Service**，選擇剛剛建立的儲存庫。
3. Render 會自動讀取 `render.yaml`（Build Command: `pip install -r requirements.txt`、Start Command: `uvicorn server:app --host 0.0.0.0 --port $PORT`，方案選 **Free**），點 **Create Web Service**。
4. 等待約 2 分鐘建置完成，就會取得類似 `https://taiwan-ebook-finder.onrender.com` 的正式公開網址，打開即可即時查詢！

## 本機執行測試
```bash
pip install -r requirements.txt
uvicorn server:app --reload --port 8000
```
接著開啟瀏覽器前往 `http://localhost:8000`。
