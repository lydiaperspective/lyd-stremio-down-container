import asyncio
import json
import os
import re
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from urllib.parse import unquote

import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import FileResponse, HTMLResponse

DB_PATH = os.getenv("DATABASE_PATH", "/data/downloads.sqlite3")
DOWNLOAD_DIR = Path(os.getenv("DOWNLOAD_DIR", "/downloads"))
UPSTREAM = os.getenv("STREMIO_UPSTREAM", "http://stremio:11470").rstrip("/")
TOKEN = os.getenv("INTERNAL_TOKEN", "change-this-token")


@contextmanager
def db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def init_db():
    with db() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY, path TEXT NOT NULL, query TEXT NOT NULL,
            headers TEXT NOT NULL, filename TEXT NOT NULL, status TEXT NOT NULL,
            progress INTEGER NOT NULL DEFAULT 0, bytes INTEGER NOT NULL DEFAULT 0,
            error TEXT NOT NULL DEFAULT '', created REAL NOT NULL, updated REAL NOT NULL
        )""")


def clean_name(value):
    value = unquote(str(value or "stremio-download"))
    value = value.replace("\\", "/").split("/")[-1]
    value = re.sub(r"[^A-Za-z0-9._ ()-]+", "_", value).strip(" .")
    return (value or "stremio-download")[:180]


def content_filename(disposition):
    match = re.search(r'filename\*?=(?:UTF-8\'\'|")?([^;"]+)', disposition or "", re.I)
    return clean_name(match.group(1).strip().strip('"')) if match else "stremio-download"


def enqueue(data):
    path = data.get("path", "")
    if not isinstance(path, str) or not path.startswith("/") or path.startswith("//"):
        raise ValueError("Only relative Stremio server paths are accepted")
    query = str(data.get("query", ""))
    headers = data.get("headers", {})
    if not isinstance(headers, dict):
        headers = {}
    safe_headers = {k: v for k, v in headers.items() if k.lower() in ("accept", "user-agent", "referer")}
    job_id = uuid.uuid4().hex[:12]
    now = time.time()
    with db() as conn:
        conn.execute(
            "INSERT INTO jobs (id,path,query,headers,filename,status,created,updated) VALUES (?,?,?,?,?,?,?,?)",
            (job_id, path, query, json.dumps(safe_headers), content_filename(data.get("filename", "")), "queued", now, now)
        )
    return job_id


def list_jobs():
    with db() as conn:
        rows = conn.execute("SELECT * FROM jobs ORDER BY created DESC").fetchall()
    return [dict(r) for r in rows]


async def worker():
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    async with httpx.AsyncClient(timeout=None, follow_redirects=True) as client:
        while True:
            job = None
            with db() as conn:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute("SELECT * FROM jobs WHERE status='queued' ORDER BY created LIMIT 1").fetchone()
                if row:
                    conn.execute("UPDATE jobs SET status='downloading',updated=? WHERE id=?", (time.time(), row["id"]))
                    job = dict(row)
            if not job:
                await asyncio.sleep(1.5)
                continue
            try:
                url = UPSTREAM + job["path"] + (("?" + job["query"]) if job["query"] else "")
                headers = json.loads(job["headers"])
                headers["Accept-Encoding"] = "identity"
                async with client.stream("GET", url, headers=headers) as response:
                    response.raise_for_status()
                    filename = job["filename"]
                    if filename == "stremio-download":
                        filename = content_filename(response.headers.get("content-disposition", ""))
                    target = DOWNLOAD_DIR / (job["id"] + "_" + clean_name(filename))
                    total = int(response.headers.get("content-length", "0") or 0)
                    written = 0
                    with target.open("wb") as out:
                        async for chunk in response.aiter_bytes(1024 * 256):
                            out.write(chunk)
                            written += len(chunk)
                            pct = int(written * 100 / total) if total else 0
                            with db() as conn:
                                conn.execute("UPDATE jobs SET bytes=?,progress=?,filename=?,updated=? WHERE id=?",
                                             (written, min(pct, 99), target.name, time.time(), job["id"]))
                with db() as conn:
                    conn.execute("UPDATE jobs SET status='completed',progress=100,bytes=?,filename=?,updated=? WHERE id=?",
                                 (written, target.name, time.time(), job["id"]))
            except Exception as exc:
                with db() as conn:
                    conn.execute("UPDATE jobs SET status='failed',error=?,updated=? WHERE id=?",
                                 (str(exc)[:500], time.time(), job["id"]))


@asynccontextmanager
async def lifespan(app):
    init_db()
    task = asyncio.create_task(worker())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="Stremio Download Manager", lifespan=lifespan)


@app.post("/internal/enqueue")
async def internal_enqueue(data: dict, authorization: str | None = Header(default=None)):
    if authorization != f"Bearer {TOKEN}":
        raise HTTPException(401, "Unauthorized")
    try:
        job_id = enqueue(data)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    return {"id": job_id, "status": "queued"}


@app.get("/api/jobs")
async def api_jobs():
    return list_jobs()


@app.post("/api/jobs/{job_id}/retry")
async def retry_job(job_id: str):
    with db() as conn:
        cur = conn.execute("UPDATE jobs SET status='queued',progress=0,bytes=0,error='',updated=? WHERE id=? AND status='failed'",
                           (time.time(), job_id))
    if not cur.rowcount:
        raise HTTPException(404, "Failed job not found")
    return {"ok": True}


@app.delete("/api/jobs/{job_id}")
async def delete_job(job_id: str):
    with db() as conn:
        row = conn.execute("SELECT filename,status FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise HTTPException(404, "Job not found")
        if row["status"] == "downloading":
            raise HTTPException(409, "Cannot delete an active download")
        conn.execute("DELETE FROM jobs WHERE id=?", (job_id,))
    if row["status"] == "completed":
        try:
            (DOWNLOAD_DIR / clean_name(row["filename"])).unlink(missing_ok=True)
        except OSError:
            pass
    return {"ok": True}


@app.get("/files/{job_id}")
async def get_file(job_id: str):
    with db() as conn:
        row = conn.execute("SELECT filename,status FROM jobs WHERE id=?", (job_id,)).fetchone()
    if not row or row["status"] != "completed":
        raise HTTPException(404, "Completed download not found")
    path = DOWNLOAD_DIR / clean_name(row["filename"])
    if not path.is_file():
        raise HTTPException(404, "File is missing")
    display_name = path.name[len(job_id) + 1:] if path.name.startswith(job_id + "_") else path.name
    return FileResponse(path, filename=display_name)


@app.get("/", response_class=HTMLResponse)
async def home():
    html = """<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Stremio Downloads</title><style>
body{font:15px system-ui;background:#111827;color:#e5e7eb;margin:0;padding:28px}
main{max-width:1000px;margin:auto}h1{font-size:25px}.sub{color:#9ca3af}
article{background:#1f2937;border:1px solid #374151;border-radius:12px;padding:16px;margin:12px 0}
.top{display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap}.name{font-weight:650;overflow-wrap:anywhere}
small{color:#9ca3af}.bar{height:7px;background:#374151;border-radius:9px;margin:12px 0;overflow:hidden}
.fill{height:100%;background:#60a5fa}.download{display:inline-block;color:#bfdbfe;margin:8px 10px 4px 4px}button{background:#374151;color:#fff;border:0;border-radius:7px;padding:7px 11px;margin:4px;cursor:pointer}
.status{color:#93c5fd;text-transform:capitalize}.error{color:#fca5a5;overflow-wrap:anywhere}
</style></head><body><main><h1>Stremio Download Manager</h1>
<p class="sub">Downloads captured from Stremio appear here automatically.</p><section id="jobs">Loading…</section></main>
<script>
async function act(url,method){await fetch(url,{method:method});load()}
async function load(){try{const jobs=await (await fetch('/api/jobs')).json();const root=document.getElementById('jobs');
root.innerHTML=jobs.length?jobs.map(j=>'<article><div class="top"><div class="name">'+esc(j.filename)+'</div><span class="status">'+esc(j.status)+'</span></div>'+
'<div class="bar"><div class="fill" style="width:'+j.progress+'%"></div></div><small>'+j.progress+'% · '+bytes(j.bytes)+' · '+new Date(j.created*1000).toLocaleString()+'</small>'+
(j.error?'<p class="error">'+esc(j.error)+'</p>':'')+'<div>'+
(j.status==='completed'?'<a class="download" href="/files/'+j.id+'">Save file</a>':'')+
(j.status==='failed'?'<button onclick="act(\'/api/jobs/'+j.id+'/retry\',\'POST\')">Retry</button>':'')+
(j.status!=='downloading'?'<button onclick="act(\'/api/jobs/'+j.id+'\',\'DELETE\')">Remove</button>':'')+'</div></article>').join(''):'<p class="sub">No downloads yet. Click Download Video in Stremio to add one.</p>'}catch(e){document.getElementById('jobs').textContent='Could not load queue.'}}
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function bytes(n){if(!n)return '0 B';let u=['B','KB','MB','GB','TB'],i=0;while(n>=1024&&i<u.length-1){n/=1024;i++}return n.toFixed(1)+' '+u[i]}
load();setInterval(load,3000);
</script></body></html>"""
    return HTMLResponse(html)
