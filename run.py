import asyncio, hashlib, hmac, json, os, shutil, sqlite3, tempfile, time
from collections import deque
from contextlib import asynccontextmanager
from urllib.parse import parse_qsl

import httpx, uvicorn
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import (InlineKeyboardButton, InlineKeyboardMarkup, LabeledPrice,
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
FREE, IOT = int(E("FREE_CREDITS", "20")), json.loads(E("IOT_WEBHOOKS", "{}") or "{}")
MODELS = ["openrouter/auto", "anthropic/claude-sonnet-4.5", "openai/gpt-4o-mini",
          "google/gemini-2.0-flash-001", "meta-llama/llama-3.3-70b-instruct:free"]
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
logs, clients = deque(maxlen=60), set()


async def log(msg):
    line = time.strftime("%H:%M:%S ") + msg
    logs.append(line)
    for ws in list(clients):
        try: await ws.send_text(line)
        except Exception: clients.discard(ws)


async def llm(messages):
    key, model = kv("or_key", E("OPENROUTER_API_KEY", "")), kv("model", E("DEFAULT_MODEL", MODELS[0]))
    async with httpx.AsyncClient(timeout=90) as c:
        if key:
            try:
                r = await c.post("https://openrouter.ai/api/v1/chat/completions",
                                 headers={"Authorization": "Bearer " + key},
                                 json={"model": model, "messages": messages})
                return r.json()["choices"][0]["message"]["content"].strip()
            except Exception as e:
                await log("OpenRouter xato, bepul zaxiraga o'tildi: %s" % type(e).__name__)
        for _ in range(3):  # kalitsiz bepul zaxira (1 javob / 45 soniya limiti bor)
            r = await c.post("https://text.pollinations.ai/openai", json={"model": "openai", "messages": messages})
            d = r.json()
            if d.get("choices"): return d["choices"][0]["message"]["content"].strip()
            await asyncio.sleep(46)
    raise HTTPException(502, "AI hozir javob bermayapti")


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
    if bot and WEBAPP_URL.startswith("https"):  # webhook: Telegram xabari uxlayotgan serverni uyg'otadi
        await bot.set_webhook(WEBAPP_URL.rstrip("/") + "/tg/" + HOOK, secret_token=HOOK)
        await log("Webhook rejimi")
    elif bot:
        await bot.delete_webhook()
        tasks.append(asyncio.create_task(dp.start_polling(bot)))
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
            "model": kv("model", MODELS[0]), "has_key": bool(kv("or_key", E("OPENROUTER_API_KEY", ""))),
            "iot": list(IOT), "price": PRICE, "logs": list(logs)}


@app.post("/api/chat")
async def api_chat(b: Chat, u=Depends(auth)):
    return {"answer": await think(u, b.text, b.system or None)}


@app.post("/api/tts")
async def tts(b: Say, u=Depends(auth)):
    import edge_tts
    p = tempfile.mktemp(suffix=".mp3")
    await edge_tts.Communicate(b.text[:1200], VOICE).save(p)
    data = open(p, "rb").read(); os.remove(p)
    return Response(data, media_type="audio/mpeg")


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
