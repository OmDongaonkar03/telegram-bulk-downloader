import asyncio, json, os, re, time, zipfile
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import quote

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.errors import FloodWaitError

load_dotenv()                  # reads settings from a local .env file (never commit it)
API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
if not API_ID or not API_HASH:
    raise SystemExit("Missing API_ID / API_HASH. Copy .env.example to .env and fill it in.")

DL = Path(os.getenv("DOWNLOAD_DIR", "downloads")); DL.mkdir(exist_ok=True)
DB = Path("jobs.json")
client = TelegramClient(os.getenv("SESSION_NAME", "session"), API_ID, API_HASH)  # reuses your existing session.session

PARTS = int(os.getenv("PARTS", "4"))  # parallel connections per file (raise to 6-8 if your line allows)
CHUNK = 512 * 1024             # bytes per request (Telegram max)
MIN_PARALLEL = 5 * 1024 * 1024 # smaller files use the normal downloader

jobs: dict[int, dict] = {}
queue: asyncio.Queue = asyncio.Queue()
running = asyncio.Event(); running.set()      # cleared = paused
current = {"id": None, "task": None}


def save():
    DB.write_text(json.dumps(list(jobs.values())))


def parse(link):
    m = re.match(r"https?://(?:t|telegram)\.me/c/(\d+)(?:/\d+)?/(\d+)", link)   # private (also topics)
    if m:
        return int(f"-100{m[1]}"), int(m[2])
    m = re.match(r"https?://(?:t|telegram)\.me/(\w+)(?:/\d+)?/(\d+)", link)     # public
    if m and m[1] != "c":
        return m[1], int(m[2])
    return None, None


def safe(s, n=60):
    return re.sub(r'[\\/:*?"<>|\r\n]+', " ", s or "").strip()[:n]


async def fetch_msgs(chat, mid, album):
    msg = await client.get_messages(chat, ids=mid)
    if not msg:
        raise ValueError("Post not found. Is the account a member of this channel?")
    if getattr(msg.chat, "noforwards", False):
        raise ValueError("Channel has 'restrict saving content' enabled")
    if album and msg.grouped_id:
        near = await client.get_messages(chat, ids=list(range(max(1, mid - 9), mid + 10)))
        return [m for m in near if m and m.grouped_id == msg.grouped_id]
    return [msg]


async def fs_retry(fn, tries=15):
    """Windows can keep a file locked for a moment (antivirus, indexer). Retry instead of failing."""
    for n in range(tries):
        try:
            return fn()
        except PermissionError:
            if n == tries - 1:
                raise
            await asyncio.sleep(0.5)


async def fast_download(m, dest, cb):
    """Download one file over PARTS parallel requests streams, writing into a .part file."""
    size = m.file.size
    total = -(-size // CHUNK)               # number of chunks
    per = -(-total // PARTS)                # chunks per part
    tmp = dest.with_name(dest.name + ".part")
    with open(tmp, "wb") as f:
        f.truncate(size)
    got = 0

    async def part(i):
        nonlocal got
        first = i * per
        if first >= total:
            return
        pos = first * CHUNK
        with open(tmp, "r+b") as f:
            async for chunk in client.iter_download(
                m.media, offset=pos, limit=min(per, total - first),
                chunk_size=CHUNK, request_size=CHUNK, file_size=size,
            ):
                f.seek(pos)
                f.write(chunk)
                pos += len(chunk)
                got += len(chunk)
                cb(got, size)

    tasks = [asyncio.create_task(part(i)) for i in range(PARTS)]
    try:
        await asyncio.gather(*tasks)
        if tmp.stat().st_size != size:
            raise IOError("Incomplete download, please retry")
        await fs_retry(lambda: tmp.replace(dest))   # antivirus can briefly lock a fresh file
    except BaseException:
        for t in tasks:                             # stop every part and wait until its file handle is closed
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await fs_retry(lambda: tmp.unlink(missing_ok=True))
        raise


async def download_one(job, m, dest, i, count):
    samples = deque()                       # rolling window for a realistic speed readout

    def cb(c, t):
        now = time.time()
        samples.append((now, c))
        while len(samples) > 1 and now - samples[0][0] > 3:
            samples.popleft()
        t0, c0 = samples[0]
        job["progress"] = round((i + c / t) / count * 100, 1)
        if now > t0:
            job["speed"] = int((c - c0) / (now - t0))

    for _ in range(3):
        try:
            if m.file.size and m.file.size >= MIN_PARALLEL:
                await fast_download(m, dest, cb)
            else:
                await client.download_media(m, file=str(dest), progress_callback=cb)
            return
        except FloodWaitError as e:
            job["error"] = f"Rate limited, waiting {e.seconds}s"
            await asyncio.sleep(e.seconds + 1)
            job["error"] = None
        except asyncio.CancelledError:
            dest.unlink(missing_ok=True)
            raise
    raise RuntimeError("Telegram rate limit kept blocking the download")


async def run(job):
    chat, mid = parse(job["link"])
    msgs = await fetch_msgs(chat, mid, job["album"])
    media = [m for m in msgs if m.media and m.file and (not job["videos_only"] or m.video)]
    if not media:
        raise ValueError("No downloadable video/media in this post")
    folder = DL / safe(str(chat).lstrip("-"), 30)
    folder.mkdir(exist_ok=True)

    for i, m in enumerate(media):
        name = m.file.name or f"{m.id}_{safe(m.message)}{m.file.ext or ''}"
        dest = folder / safe(name, 120)
        if not (dest.exists() and dest.stat().st_size == m.file.size):   # skip if already downloaded
            await download_one(job, m, dest, i, len(media))
        job["files"].append({
            "name": dest.name, "size": dest.stat().st_size,
            "url": "/files/" + quote(dest.relative_to(DL).as_posix()),
        })


async def worker():
    while True:
        jid = await queue.get()
        await running.wait()
        job = jobs.get(jid)
        if not job or job["status"] != "queued":
            continue
        job.update(status="downloading", progress=0, speed=0, error=None, files=[], cancel=False)
        save()
        task = asyncio.create_task(run(job))
        current.update(id=jid, task=task)
        try:
            await task
            job.update(status="done", progress=100, speed=0)
        except asyncio.CancelledError:
            if not job.get("cancel"):
                raise
            job.update(status="cancelled", speed=0)
        except Exception as e:
            job.update(status="failed", error=str(e) or type(e).__name__, speed=0)
        current.update(id=None, task=None)
        save()


@asynccontextmanager
async def lifespan(app):
    try:
        import cryptg  # noqa: F401
    except ImportError:
        print("\n[!] 'cryptg' is not installed: downloads will be much slower. Run: pip install cryptg\n")
    await client.start()
    if DB.exists():
        for j in json.loads(DB.read_text()):
            if j["status"] in ("queued", "downloading"):
                j["status"] = "queued"
                queue.put_nowait(j["id"])
            jobs[j["id"]] = j
    w = asyncio.create_task(worker())
    yield
    w.cancel()
    await client.disconnect()


app = FastAPI(lifespan=lifespan)


class AddReq(BaseModel):
    text: str
    videos_only: bool = True
    album: bool = False


@app.post("/api/add")
async def add(req: AddReq):
    links = re.findall(r"https?://(?:t|telegram)\.me/[^\s]+", req.text)
    existing = {j["link"] for j in jobs.values() if j["status"] != "failed"}
    added = skipped = 0
    for link in dict.fromkeys(links):                 # dedupe, keep order
        if link in existing or parse(link)[0] is None:
            skipped += 1
            continue
        jid = max(jobs, default=0) + 1
        jobs[jid] = dict(id=jid, link=link, status="queued", progress=0, speed=0, error=None,
                         files=[], videos_only=req.videos_only, album=req.album, cancel=False)
        queue.put_nowait(jid)
        added += 1
    save()
    return {"added": added, "skipped": skipped}


@app.get("/api/jobs")
async def list_jobs():
    return {"jobs": list(jobs.values()), "paused": not running.is_set()}


@app.post("/api/cancel/{jid}")
async def cancel(jid: int):
    job = jobs.get(jid)
    if not job:
        raise HTTPException(404, "Job not found")
    if job["status"] == "queued":
        job["status"] = "cancelled"
    elif job["status"] == "downloading" and current["id"] == jid:
        job["cancel"] = True
        current["task"].cancel()
    save()
    return {"ok": True}


@app.post("/api/retry/{jid}")
async def retry(jid: int):
    job = jobs[jid]
    if job["status"] in ("failed", "cancelled"):
        job.update(status="queued", error=None, progress=0)
        queue.put_nowait(jid)
        save()
    return {"ok": True}


@app.post("/api/retry-failed")
async def retry_failed():
    for jid, j in jobs.items():
        if j["status"] == "failed":
            j.update(status="queued", error=None, progress=0)
            queue.put_nowait(jid)
    save()
    return {"ok": True}


@app.post("/api/pause")
async def pause():
    running.clear()
    return {"paused": True}


@app.post("/api/resume")
async def resume():
    running.set()
    return {"paused": False}


@app.post("/api/clear")
async def clear(scope: str = "finished"):
    # scope: failed | done | finished (done + failed + cancelled)
    allowed = {"failed": ("failed",), "done": ("done",), "finished": ("done", "failed", "cancelled")}[scope]
    for jid in [k for k, j in jobs.items() if j["status"] in allowed]:
        del jobs[jid]
    save()
    return {"ok": True}


@app.delete("/api/job/{jid}")
async def remove(jid: int):
    job = jobs.get(jid)
    if not job:
        raise HTTPException(404, "Job not found")
    if job["status"] == "downloading":
        raise HTTPException(400, "Cancel the download first")
    del jobs[jid]                       # a queued job that was removed is skipped by the worker
    save()
    return {"ok": True}


@app.get("/api/zip")
async def zip_all():
    out = Path("all_downloads.zip")
    with zipfile.ZipFile(out, "w", zipfile.ZIP_STORED) as z:       # videos are already compressed
        for p in DL.rglob("*"):
            if p.is_file():
                z.write(p, p.relative_to(DL))
    return FileResponse(out, filename="telegram_downloads.zip")


app.mount("/files", StaticFiles(directory=DL), name="files")
app.mount("/", StaticFiles(directory="static", html=True), name="static")
