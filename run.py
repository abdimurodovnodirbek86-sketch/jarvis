import asyncio, base64, hashlib, hmac, json, os, shutil, sqlite3, subprocess, time
from collections import deque
from contextlib import asynccontextmanager
from urllib.parse import parse_qsl, quote

import httpx, uvicorn
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import (BufferedInputFile, InlineKeyboardButton, InlineKeyboardMarkup, LabeledPrice,
                           Message, PreCheckoutQuery, Update, WebAppInfo)
from fastapi import Depends, FastAPI, Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

BASE = os.path.dirname(os.path.abspath(__file__))
if os.path.exists(os.path.join(BASE, ".env")):
    for ln in open(os.path.join(BASE, ".env"), encoding="utf-8"):
        if "=" in ln and not ln.strip().startswith("#"):
            k, v = ln.strip().split("=", 1)
            os.environ.setdefault(k, v.strip().strip('"'))
E = os.environ.get
TOKEN, OWNER = E("BOT_TOKEN", ""), int(E("OWNER_ID", "0") or 0)
WEBAPP_URL = E("WEBAPP_URL", "") or E("RENDER_EXTERNAL_URL", "")  # Render URL ni o'zi beradi
PORT = int(E("PORT", "8000"))
HOOK = hashlib.sha256(TOKEN.encode()).hexdigest()[:40]
VOICE, PRICE = E("TTS_VOICE", "uz-UZ-SardorNeural"), int(E("STARS_PRICE", "150"))
# STT: asosiy yo'l bepul Google (kalitsiz). STT_URL faqat Groq/OpenAI kabi multipart xizmat uchun (ixtiyoriy).
STT_URL, STT_KEY, STT_MODEL = E("STT_URL", ""), E("STT_KEY", ""), E("STT_MODEL", "whisper-large-v3")
STT_LANG = E("STT_LANG", "uz-UZ")
GKEY = "AIzaSyBOti4mM-6x9WDnZIjIeyEU21OpBXqWBgw"
FREE, IOT = int(E("FREE_CREDITS", "20")), json.loads(E("IOT_WEBHOOKS", "{}") or "{}")
MODELS = ["openrouter/auto", "anthropic/claude-sonnet-4.5", "openai/gpt-4o-mini",
          "google/gemini-2.0-flash-001", "meta-llama/llama-3.3-70b-instruct:free"]
if E("DEFAULT_MODEL") and E("DEFAULT_MODEL") not in MODELS: MODELS.insert(0, E("DEFAULT_MODEL"))
LLM_BASE = E("LLM_URL", "https://openrouter.ai/api/v1").rstrip("/")  # istalgan OpenAI-mos xizmat (GitHub Models, Gemini, OpenRouter...)
SYSTEM = ("Sen J.A.R.V.I.S., foydalanuvchining shaxsiy AI yordamchisisan. O'zbek tilida (lotin) "
          "qisqa, aniq va do'stona javob ber; foydalanuvchi boshqa tilda yozsa, o'sha tilda.")

db = sqlite3.connect(os.path.join(BASE, "jarvis.db"), check_same_thread=False)
db.row_factory = sqlite3.Row
db.executescript("""
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, name TEXT, credits INT, pro_until REAL DEFAULT 0);
CREATE TABLE IF NOT EXISTS msgs(id INTEGER PRIMARY KEY, uid INT, role TEXT, content TEXT);
CREATE TABLE IF NOT EXISTS rem(id INTEGER PRIMARY KEY, uid INT, due REAL, text TEXT, done INT DEFAULT 0);
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);""")


def q(sql, a=()):
    cur = db.execute(sql, a); db.commit(); return cur.fetchall()


def kv(k, d=""):
    r = q("SELECT v FROM kv WHERE k=?", (k,)); return r[0][0] if r else d


def user(u):
    q("INSERT OR IGNORE INTO users(id,name,credits) VALUES(?,?,?)", (u["id"], u.get("first_name", ""), FREE))
    return q("SELECT * FROM users WHERE id=?", (u["id"],))[0]


bot = Bot(TOKEN) if TOKEN else None
dp = Dispatcher()
logs, clients, LLM_LOCK = deque(maxlen=60), set(), asyncio.Lock()


async def log(msg):
    line = time.strftime("%H:%M:%S ") + msg
    logs.append(line)
    print(line, flush=True)  # Render Logs'da ham ko'rinadi
    for ws in list(clients):
        try: await ws.send_text(line)
        except Exception: clients.discard(ws)


async def llm(messages):
    key, model = kv("or_key", E("LLM_KEY") or E("OPENROUTER_API_KEY", "")), kv("model", E("DEFAULT_MODEL", MODELS[0]))
    async with httpx.AsyncClient(timeout=90) as c:
        if key:
            try:
                r = await c.post(LLM_BASE + "/chat/completions",
                                 headers={"Authorization": "Bearer " + key},
                                 json={"model": model, "messages": messages})
                try: d = r.json()
                except ValueError: d = {}
                if d.get("choices"): return d["choices"][0]["message"]["content"].strip()
                await log("AI %s [%s]: %s" % (r.status_code, model, r.text[:150].replace("\n", " ")))
            except Exception as e:
                await log("AI xizmati xato (kalit/model nomini tekshiring), bepul zaxiraga o'tildi: %s" % type(e).__name__)
        async with LLM_LOCK:  # kalitsiz bepul zaxira (1 javob / 45 soniya limiti bor)
            for _ in range(3):
                try:
                    r = await c.post("https://text.pollinations.ai/openai", json={"model": "openai", "messages": messages})
                    d = r.json()
                    if d.get("choices"): return d["choices"][0]["message"]["content"].strip()
                except Exception as e:
                    await log("Zaxira AI xato: %s" % type(e).__name__)
                await asyncio.sleep(46)
    raise HTTPException(502, "AI hozir javob bermayapti")


async def speak(text):
    """Matn -> mp3. 1) Edge-TTS (uz-UZ ovozi), 2) Pollinations zaxira."""
    text = text[:1200]
    try:
        import edge_tts
        out = b""
        async for ch in edge_tts.Communicate(text, VOICE).stream():
            if ch["type"] == "audio": out += ch["data"]
        if out: return out
    except Exception as e:
        await log("Edge-TTS xato: %s" % type(e).__name__)
    async with httpx.AsyncClient(timeout=60) as c:
        r = await c.get("https://text.pollinations.ai/" + quote(text), params={"model": "openai-audio", "voice": "nova"})
        if r.status_code == 200 and r.headers.get("content-type", "").startswith("audio"): return r.content
    raise HTTPException(503, "Ovoz sintezi ishlamadi")


def ffmpeg(data, fmt):
    import imageio_ffmpeg
    p = subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), "-loglevel", "error", "-i", "pipe:0",
                        "-ac", "1", "-ar", "16000", "-f", fmt, "pipe:1"],
                       input=data, capture_output=True, timeout=60)
    if p.returncode or not p.stdout: raise RuntimeError("audio o'girilmadi")
    return p.stdout


def to_wav(data): return ffmpeg(data, "wav")
def to_pcm(data): return ffmpeg(data, "s16le")


async def stt(data):
    """Ovoz -> matn. 1) Google (bepul, kalitsiz), 2) STT_URL (Groq/OpenAI, ixtiyoriy), 3) Pollinations zaxira."""
    try:
        pcm = await asyncio.to_thread(to_pcm, data)
    except Exception as e:
        await log("Audio o'girishda xato: %s" % type(e).__name__)
        raise HTTPException(400, "Audio formati tushunarsiz. Qayta yozib ko'ring.")
    async with httpx.AsyncClient(timeout=90) as c:
        # 1) Google
        try:
            r = await c.post("https://www.google.com/speech-api/v2/recognize",
                             params={"client": "chromium", "lang": STT_LANG, "key": GKEY},
                             headers={"Content-Type": "audio/l16; rate=16000"}, content=pcm)
            for ln in r.text.splitlines():
                try: d = json.loads(ln)
                except ValueError: continue
                for res in d.get("result", []):
                    alt = res.get("alternative") or [{}]
                    if alt[0].get("transcript"): return alt[0]["transcript"].strip()
            await log("Google STT %s: %s" % (r.status_code, r.text[:100].replace("\n", " ")))
        except Exception as e:
            await log("Google STT xato: %s" % type(e).__name__)
        # 2) Groq / OpenAI (multipart). Hugging Face endi pullik, shuning uchun o'tkazib yuboriladi.
        if STT_URL and "huggingface" not in STT_URL:
            try:
                wav = await asyncio.to_thread(to_wav, data)
                r = await c.post(STT_URL, headers={"Authorization": "Bearer " + STT_KEY},
                                 data={"model": STT_MODEL, "language": STT_LANG[:2]},
                                 files={"file": ("a.wav", wav, "audio/wav")})
                d = r.json()
                if "text" in d: return d["text"].strip()
                await log("STT %s: %s" % (r.status_code, str(d)[:120]))
            except Exception as e:
                await log("STT_URL xato: %s" % type(e).__name__)
        # 3) Pollinations
        try:
            wav = await asyncio.to_thread(to_wav, data)
            r = await c.post("https://text.pollinations.ai/openai", json={"model": "openai-audio", "messages": [{
                "role": "user", "content": [
                    {"type": "text", "text": "Transcribe this audio exactly, in its original language (likely Uzbek). Reply with the transcription only."},
                    {"type": "input_audio", "input_audio": {"data": base64.b64encode(wav).decode(), "format": "wav"}}]}]})
            d = r.json()
            if d.get("choices"): return d["choices"][0]["message"]["content"].strip()
            await log("Pollinations STT: " + str(d)[:100])
        except Exception as e:
            await log("Pollinations STT xato: %s" % type(e).__name__)
    raise HTTPException(503, "Ovozni matnga o'girib bo'lmadi. Aniqroq va balandroq gapirib qayta urinib ko'ring.")


async def think(u, text, system=None):
    row = user(u)
    pro = row["pro_until"] > time.time() or u["id"] == OWNER
    if not pro and row["credits"] <= 0:
        raise HTTPException(402, "Kredit tugadi. PRO bo'limidan obuna oling.")
    hist = q("SELECT role,content FROM msgs WHERE uid=? ORDER BY id DESC LIMIT 12", (u["id"],))[::-1]
    msgs = [{"role": "system", "content": system or SYSTEM}] + \
           [{"role": r["role"], "content": r["content"][:1500]} for r in hist] + [{"role": "user", "content": text}]
    await log("AI o'ylayapti: " + text[:40])
    ans = await llm(msgs)
    q("INSERT INTO msgs(uid,role,content) VALUES(?,?,?)", (u["id"], "user", text))
    q("INSERT INTO msgs(uid,role,content) VALUES(?,?,?)", (u["id"], "assistant", ans))
    if not pro: q("UPDATE users SET credits=credits-1 WHERE id=?", (u["id"],))
    await log("Javob tayyor (%d belgi)" % len(ans))
    return ans


def verify(init):
    d = dict(parse_qsl(init, keep_blank_values=True)); h = d.pop("hash", "")
    s = "\n".join("%s=%s" % kv_ for kv_ in sorted(d.items()))
    key = hmac.new(b"WebAppData", TOKEN.encode(), hashlib.sha256).digest()
    ok = hmac.compare_digest(hmac.new(key, s.encode(), hashlib.sha256).hexdigest(), h)
    return json.loads(d["user"]) if ok and "user" in d and time.time() - int(d.get("auth_date", 0)) < 86400 else None


def auth(x_init: str = Header("")):
    u = verify(x_init)
    if not u: raise HTTPException(401, "Telegram orqali oching")
    return u


def owner(u=Depends(auth)):
    if u["id"] != OWNER: raise HTTPException(403, "Faqat egasi uchun")
    return u


# ---------------------------------------------------------------- Telegram bot
@dp.message(CommandStart())
async def start(m: Message):
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="⚡ J.A.R.V.I.S. HUD", web_app=WebAppInfo(url=WEBAPP_URL))]]) if WEBAPP_URL.startswith("https") else None
    await m.answer("Salom! Men J.A.R.V.I.S. Yozing yoki HUD ni oching.", reply_markup=kb)


@dp.pre_checkout_query()
async def pre(c: PreCheckoutQuery):
    await c.answer(ok=True)


@dp.message(F.successful_payment)
async def paid(m: Message):
    uid = m.from_user.id; user({"id": uid, "first_name": m.from_user.first_name})
    q("UPDATE users SET pro_until=MAX(pro_until,?)+? WHERE id=?", (time.time(), 30 * 86400, uid))
    await log("PRO to'lov: %s" % uid); await m.answer("✅ PRO 30 kunga yoqildi!")


@dp.message(F.voice)
async def voice(m: Message):
    u = {"id": m.from_user.id, "first_name": m.from_user.first_name}
    try:
        f = await bot.get_file(m.voice.file_id)
        text = await stt((await bot.download_file(f.file_path)).read())
        await m.answer("🎙 " + text)
        ans = await think(u, text)
        await m.answer(ans)
        try: await m.answer_voice(BufferedInputFile(await speak(ans), "jarvis.mp3"))
        except Exception: pass
    except HTTPException as e:
        await m.answer(str(e.detail))
    except Exception as e:
        await m.answer("Ovoz xatosi: %s" % type(e).__name__)


@dp.message(F.text)
async def chat(m: Message):
    try:
        await m.answer(await think({"id": m.from_user.id, "first_name": m.from_user.first_name}, m.text))
    except HTTPException as e:
        await m.answer(str(e.detail))


async def reminders():
    while True:
        for r in q("SELECT * FROM rem WHERE done=0 AND due<=?", (time.time(),)):
            try: await bot.send_message(r["uid"], "⏰ " + r["text"])
            except Exception: pass
            q("UPDATE rem SET done=1 WHERE id=?", (r["id"],))
        await asyncio.sleep(15)


@asynccontextmanager
async def lifespan(app):
    tasks = [asyncio.create_task(reminders())]
    try:
        if bot and WEBAPP_URL.startswith("https"):  # webhook: Telegram xabari uxlayotgan serverni uyg'otadi
            await bot.set_webhook(WEBAPP_URL.rstrip("/") + "/tg/" + HOOK, secret_token=HOOK)
            await log("Webhook rejimi")
        elif bot:
            await bot.delete_webhook()
            tasks.append(asyncio.create_task(dp.start_polling(bot)))
    except Exception as e:  # webhook xatosi serverni to'xtatib qo'ymasin
        await log("Bot ulanishida xato: %s" % type(e).__name__)
    yield
    for t in tasks: t.cancel()


app = FastAPI(lifespan=lifespan)


class Chat(BaseModel): text: str; system: str = ""
class Say(BaseModel): text: str
class Rem(BaseModel): minutes: int; text: str
class Cmd(BaseModel): cmd: str
class Iot(BaseModel): name: str
class Grant(BaseModel): id: int; credits: int = 0; pro_days: int = 0
class Cfg(BaseModel): key: str = ""; model: str = ""


bg = set()


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/tg/{h}")
async def tg_hook(h: str, r: Request):
    if h != HOOK or r.headers.get("X-Telegram-Bot-Api-Secret-Token") != HOOK:
        raise HTTPException(403)
    upd = Update.model_validate(await r.json(), context={"bot": bot})
    t = asyncio.create_task(dp.feed_update(bot, upd))  # darhol 200 qaytaramiz, AI sekin bo'lishi mumkin
    bg.add(t); t.add_done_callback(bg.discard)
    return {"ok": True}


@app.get("/api/state")
async def state(u=Depends(auth)):
    r = user(u)
    return {"name": u.get("first_name"), "credits": r["credits"], "owner": u["id"] == OWNER,
            "pro": max(0, int((r["pro_until"] - time.time()) / 86400)), "models": MODELS,
            "model": kv("model", E("DEFAULT_MODEL", MODELS[0])), "has_key": bool(kv("or_key", E("LLM_KEY") or E("OPENROUTER_API_KEY", ""))),
            "iot": list(IOT), "price": PRICE, "logs": list(logs)}


@app.post("/api/chat")
async def api_chat(b: Chat, u=Depends(auth)):
    return {"answer": await think(u, b.text, b.system or None)}


@app.post("/api/tts")
async def tts(b: Say, u=Depends(auth)):
    return Response(await speak(b.text), media_type="audio/mpeg")


@app.post("/api/stt")
async def api_stt(r: Request, u=Depends(auth)):
    data = await r.body()
    if not 500 < len(data) < 8000000: raise HTTPException(400, "Audio yo'q yoki juda katta")
    t = await stt(data)
    await log("Ovoz: " + t[:40])
    return {"text": t}


@app.post("/api/remind")
async def remind(b: Rem, u=Depends(auth)):
    q("INSERT INTO rem(uid,due,text) VALUES(?,?,?)", (u["id"], time.time() + b.minutes * 60, b.text))
    await log("Eslatma: %d daqiqadan keyin" % b.minutes); return {"ok": True}


@app.get("/api/sys")
async def sysinfo(u=Depends(owner)):
    du = shutil.disk_usage("/"); out = {"load": os.getloadavg(), "disk_free_gb": round(du.free / 1e9, 1)}
    if shutil.which("termux-battery-status"):
        p = await asyncio.create_subprocess_shell("termux-battery-status", stdout=asyncio.subprocess.PIPE)
        out["battery"] = json.loads((await p.communicate())[0] or b"{}")
    return out


@app.post("/api/shell")
async def shell(b: Cmd, u=Depends(owner)):
    await log("SHELL: " + b.cmd[:60])
    p = await asyncio.create_subprocess_shell(b.cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    try: out = (await asyncio.wait_for(p.communicate(), 20))[0].decode(errors="replace")
    except asyncio.TimeoutError: p.kill(); out = "(20 soniyada tugamadi, to'xtatildi)"
    return {"out": out[-3000:]}


@app.post("/api/iot")
async def iot(b: Iot, u=Depends(owner)):
    if b.name not in IOT: raise HTTPException(404, "Noma'lum qurilma")
    async with httpx.AsyncClient(timeout=10) as c: r = await c.get(IOT[b.name])
    await log("IoT: %s -> %s" % (b.name, r.status_code)); return {"status": r.status_code}


@app.post("/api/invoice")
async def invoice(u=Depends(auth)):
    link = await bot.create_invoice_link(title="J.A.R.V.I.S. PRO", description="30 kunlik cheksiz AI",
                                         payload="pro30", provider_token="", currency="XTR",
                                         prices=[LabeledPrice(label="PRO 30 kun", amount=PRICE)])
    return {"link": link}


@app.get("/api/admin/users")
async def users(u=Depends(owner)):
    return [dict(r) for r in q("SELECT * FROM users ORDER BY id DESC LIMIT 100")]


@app.post("/api/admin/grant")
async def grant(b: Grant, u=Depends(owner)):
    q("UPDATE users SET credits=credits+?, pro_until=MAX(pro_until,?)+? WHERE id=?",
      (b.credits, time.time(), b.pro_days * 86400, b.id)); return {"ok": True}


@app.post("/api/settings")
async def settings(b: Cfg, u=Depends(owner)):
    if b.key: q("INSERT OR REPLACE INTO kv VALUES('or_key',?)", (b.key,))
    if b.model: q("INSERT OR REPLACE INTO kv VALUES('model',?)", (b.model,))
    await log("Sozlamalar yangilandi"); return {"ok": True}


@app.websocket("/ws")
async def ws(w: WebSocket):
    await w.accept(); clients.add(w)
    try:
        while True: await w.receive_text()
    except WebSocketDisconnect: clients.discard(w)


app.mount("/", StaticFiles(directory=os.path.join(BASE, "webapp"), html=True), name="web")

if __name__ == "__main__":
    if not TOKEN or not OWNER: raise SystemExit(".env da BOT_TOKEN va OWNER_ID ni to'ldiring")
    uvicorn.run(app, host="0.0.0.0", port=PORT)
