import asyncio, base64, hashlib, hmac, json, os, shutil, sqlite3, subprocess, time
from collections import deque
from contextlib import asynccontextmanager
from urllib.parse import parse_qsl, quote

import httpx, uvicorn
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import (BufferedInputFile, CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, LabeledPrice,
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
STT_URL, STT_KEY, STT_MODEL = E("STT_URL", ""), E("STT_KEY", ""), E("STT_MODEL", "whisper-large-v3")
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
                r = await c.post("https://text.pollinations.ai/openai", json={"model": "openai", "messages": messages})
                d = r.json()
                if d.get("choices"): return d["choices"][0]["message"]["content"].strip()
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


def to_wav(data, mp3=False, br="24k", sr="16000", t=None):
    import imageio_ffmpeg
    fmt = ["-c:a", "libmp3lame", "-b:a", br, "-f", "mp3"] if mp3 else ["-f", "wav"]  # mp3 ~10x kichik
    p = subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), "-loglevel", "error"] + (["-t", str(t)] if t else []) +
                       ["-i", "pipe:0", "-ac", "1", "-ar", sr] + fmt + ["pipe:1"],
                       input=data, capture_output=True, timeout=60)
    if p.returncode or not p.stdout: raise RuntimeError("audio o'girilmadi")
    return p.stdout


async def stt(data):
    """Ovoz -> matn. STT_URL berilsa (Groq/OpenAI/...) o'sha, bo'lmasa Pollinations (kalitsiz)."""
    try: wav = await asyncio.to_thread(to_wav, data)
    except Exception as e: raise HTTPException(500, "Audio o'girilmadi (ffmpeg): %s %s" % (type(e).__name__, str(e)[:100]))
    err = "" if STT_URL else "Render Environment da STT_URL / STT_KEY yo'q."
    async with httpx.AsyncClient(timeout=90) as c:
        try:
            if STT_URL:
                if "huggingface" in STT_URL:  # HF: xom audio baytlari
                    r = await c.post(STT_URL, headers={"Authorization": "Bearer " + STT_KEY, "Content-Type": "audio/wav"}, content=wav)
                else:  # Groq / OpenAI: multipart
                    r = await c.post(STT_URL, headers={"Authorization": "Bearer " + STT_KEY},
                                     data={"model": STT_MODEL, "language": "uz"}, files={"file": ("a.wav", wav, "audio/wav")})
                d = r.json()
                if "text" in d: return d["text"].strip()
                err = "STT %s: %s" % (r.status_code, str(d)[:150]); await log(err)
            # chat-audio usuli: kalitsiz Pollinations yoki STT_CHAT_URL/KEY/MODEL (masalan Gemini OpenAI-mos manzil)
            custom = bool(E("STT_CHAT_URL"))  # Gemini kabi xizmatda hajm cheklovi yo'q; Pollinations ~14000 belgi
            for br, sr, tt in ([("24k", "16000", None)] if custom else
                               [("16k", "16000", None), ("8k", "16000", None), ("8k", "8000", None), ("8k", "8000", 9)]):
                mp3 = await asyncio.to_thread(to_wav, data, True, br, sr, tt)
                if custom or len(mp3) * 4 // 3 < 13300: break
            ck = E("STT_CHAT_KEY", "")
            r = await c.post(E("STT_CHAT_URL", "https://text.pollinations.ai/openai"),
                             headers={"Authorization": "Bearer " + ck} if ck else {},
                             json={"model": E("STT_CHAT_MODEL", "openai-audio"), "messages": [{
                "role": "user", "content": [
                    {"type": "text", "text": "Transcribe this audio exactly, in its original language (likely Uzbek). Reply with the transcription only."},
                    {"type": "input_audio", "input_audio": {"data": base64.b64encode(mp3).decode(), "format": "mp3"}}]}]})
            try: d = r.json()
            except ValueError: d = {"raw": r.text[:120]}
            if isinstance(d, dict) and d.get("choices"): return d["choices"][0]["message"]["content"].strip()
            e2 = "AI-STT %s: %s" % (r.status_code, str(d)[:140]); err = (err + " | " + e2) if err else e2; await log(e2)
        except Exception as e:
            err = err or "STT xato: %s %s" % (type(e).__name__, str(e)[:80]); await log(err)
    raise HTTPException(503, "Ovoz o'girilmadi. " + err)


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


# ---------------------------------------------------------------- Profil stilisti (mavsum / bayram / sevgi)
TZH = int(E("TZ_HOURS", "5"))
PENDING = {}
THEMES = {
    "yangi_yil": ("🎄 Yangi yil", "Yangi yil, yangi orzular va quvonch", "festive new year night, glowing christmas tree, golden lights, falling snow, neon cyan accents, centered digital art"),
    "qish": ("❄️ Qish", "qishning sokin kayfiyati, issiq choy va qor", "cozy winter night, snowflakes, warm lit window, cyan and gold glow, centered illustration"),
    "bahor": ("🌸 Bahor", "bahor, gullar va yangi boshlanishlar", "spring blossoms, soft sunrise, pastel pink and green, centered illustration"),
    "navroz": ("🌷 Navro'z", "Navro'z bayrami, sumalak va bahor quvonchi", "navruz spring festival, tulips, sumalak pot, uzbek ornament, golden and turquoise, centered illustration"),
    "yoz": ("☀️ Yoz", "yoz, quyosh va dengiz kayfiyati", "summer sunset beach, warm orange and cyan, centered illustration"),
    "kuz": ("🍂 Kuz", "kuz, sariq barglar va sokinlik", "autumn golden leaves, misty morning, amber tones, centered illustration"),
    "sevgi": ("💞 Sevgi", "romantik, sevgi va mehr", "romantic glowing hearts, soft pink and gold neon, bokeh lights, centered illustration"),
    "hayit": ("🌙 Hayit", "Hayit bayrami muborak, mehr va ezgulik", "eid celebration, crescent moon, lanterns, gold and teal, uzbek patterns, centered illustration"),
    "ramazon": ("🕌 Ramazon", "Ramazon oyi, sabr va ibodat", "ramadan night, crescent moon and mosque silhouette, lanterns, gold and deep blue, centered"),
    "mustaqillik": ("🇺🇿 Mustaqillik", "Mustaqillik kuni, vatan va g'urur", "uzbekistan independence day, blue white green colors, registan, fireworks, centered"),
    "ayollar": ("🌷 8-mart", "8-mart, ayollar bayrami va mehr", "womens day flowers, tulips and mimosa, pastel colors, centered illustration"),
    "oqituvchi": ("📚 O'qituvchilar kuni", "ustozlarga hurmat va minnatdorchilik", "teachers day, books, apple and flowers, warm colors, centered illustration"),
    "konstitutsiya": ("📜 Konstitutsiya kuni", "Konstitutsiya kuni, huquq va adolat", "constitution day, scales of justice, uzbek blue and gold, centered"),
}


def auto_theme():
    t = time.gmtime(time.time() + TZH * 3600); m, d = t.tm_mon, t.tm_mday
    fixed = {(2, 14): "sevgi", (3, 8): "ayollar", (3, 21): "navroz", (9, 1): "mustaqillik", (10, 1): "oqituvchi", (12, 8): "konstitutsiya"}
    if (m, d) in fixed: return fixed[(m, d)]
    if (m == 12 and d >= 20) or (m == 1 and d <= 7): return "yangi_yil"
    return "qish" if m in (12, 1, 2) else "bahor" if m in (3, 4, 5) else "yoz" if m in (6, 7, 8) else "kuz"


PARTNER = int(E("PARTNER_ID", "0") or 0)


def auto_enabled():
    return bool(E("TG_SESSION") and E("TG_API_ID") and E("TG_API_HASH"))


async def make_bio(th):
    try:
        txt = await llm([{"role": "system", "content": "Telegram profil bio yozuvchisan. Faqat bitta qisqa o'zbekcha (lotin) bio yoz: 60 belgidan oshmasin, 1-2 emoji, qo'shtirnoqsiz, boshqa hech narsa yozma."},
                         {"role": "user", "content": "Mavzu: " + THEMES[th][1]}])
        txt = txt.strip().strip('"«»')[:70]
        if txt: return txt
    except Exception: pass
    return THEMES[th][0]


async def make_image(th):
    async with httpx.AsyncClient(timeout=120, follow_redirects=True) as c:
        r = await c.get("https://image.pollinations.ai/prompt/" + quote(THEMES[th][2]),
                        params={"width": 768, "height": 768, "nologo": "true", "seed": int(time.time()) % 10000})
        if r.status_code == 200 and r.headers.get("content-type", "").startswith("image"): return r.content
    raise HTTPException(503, "Rasm yaratilmadi (Pollinations band)")


async def apply_profile(bio, img, ses="TG_SESSION"):
    """Shaxsiy akkauntni o'zgartiradi (Telethon, TG_SESSION kerak). Bot API buni qila olmaydi."""
    from telethon import TelegramClient, functions
    from telethon.sessions import StringSession
    c = TelegramClient(StringSession(E(ses)), int(E("TG_API_ID")), E("TG_API_HASH"))
    await c.connect()
    try:
        if not await c.is_user_authorized(): raise HTTPException(401, "TG_SESSION eskirgan, qayta oling")
        await c(functions.account.UpdateProfileRequest(about=bio[:70]))
        await c(functions.photos.UploadProfilePhotoRequest(file=await c.upload_file(img, file_name="profil.jpg")))
    finally:
        await c.disconnect()


@dp.message(Command("mavzu"))
async def theme_cmd(m: Message):
    if m.from_user.id != OWNER: return
    p = (m.text or "").split(None, 1)
    arg = p[1].strip().lower() if len(p) > 1 else ""
    if not arg:
        return await m.answer("Mavzular: " + ", ".join(THEMES) + "\nHozirgi mavsum/bayram: %s\n\n/mavzu avto yoki /mavzu sevgi kabi yozing. Bot bio va rasm tayyorlab beradi." % auto_theme())
    th = auto_theme() if arg == "avto" else arg
    if th not in THEMES: return await m.answer("Bunday mavzu yo'q. /mavzu")
    await m.answer("⏳ %s uchun bio va rasm tayyorlanyapti..." % THEMES[th][0])
    try:
        bio = await make_bio(th); img = await make_image(th)
    except Exception as e:
        return await m.answer("Xato: %s" % getattr(e, "detail", type(e).__name__))
    PENDING[OWNER] = (th, bio, img)
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="✅ Akkauntga qo'llash", callback_data="applyprof")]]) if auto_enabled() else None
    tip = "" if kb else "\n\nQo'lda: rasmni saqlang, Telegram → Profil → rasmni almashtiring; bio'ni nusxa olib joylang."
    await m.answer_photo(BufferedInputFile(img, "profil.jpg"), caption="%s\nBio: %s%s" % (THEMES[th][0], bio, tip), reply_markup=kb)


@dp.callback_query(F.data == "applyprof")
async def apply_cb(c: CallbackQuery):
    if c.from_user.id != OWNER or OWNER not in PENDING: return await c.answer("Avval /mavzu yuboring", show_alert=True)
    th, bio, img = PENDING[OWNER]
    await c.answer("Qo'llanmoqda...")
    try:
        await apply_profile(bio, img)
        q("INSERT OR REPLACE INTO kv VALUES('last_theme',?)", (th,))
        await c.message.answer("✅ Profil yangilandi: %s" % THEMES[th][0])
    except Exception as e:
        await c.message.answer("Xato: %s" % getattr(e, "detail", "%s %s" % (type(e).__name__, str(e)[:100])))


def crop_half(data, right):
    import imageio_ffmpeg
    vf = "crop=iw/2:ih:%s:0" % ("iw/2" if right else "0")
    p = subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), "-loglevel", "error", "-i", "pipe:0", "-vf", vf,
                        "-frames:v", "1", "-f", "image2", "-c:v", "mjpeg", "-q:v", "3", "pipe:1"],
                       input=data, capture_output=True, timeout=60)
    if p.returncode or not p.stdout: raise RuntimeError("rasm kesilmadi")
    return p.stdout


async def make_pair(th):
    """Bitta keng rasm yaratib, chap va o'ng yarmini kesadi: yonma-yon qo'yilsa to'liq rasm bo'ladi."""
    async with httpx.AsyncClient(timeout=150, follow_redirects=True) as c:
        r = await c.get("https://image.pollinations.ai/prompt/" + quote(THEMES[th][2] + ", wide panoramic couple avatar split into two matching halves, left and right halves complement each other, romantic"),
                        params={"width": 1536, "height": 768, "nologo": "true", "seed": int(time.time()) % 10000})
        if not (r.status_code == 200 and r.headers.get("content-type", "").startswith("image")):
            raise HTTPException(503, "Rasm yaratilmadi (Pollinations band)")
    return [await asyncio.to_thread(crop_half, r.content, False), await asyncio.to_thread(crop_half, r.content, True)]


async def make_bios(th):
    try:
        t = await llm([{"role": "system", "content": "Sevishganlar uchun bir-birini to'ldiradigan ikkita Telegram bio yoz. Aynan 2 qator: 1-qator bir sherik uchun, 2-qator ikkinchi sherik uchun. Har biri 60 belgidan oshmasin, o'zbekcha (lotin), 1-2 emoji, qo'shtirnoqsiz, raqamsiz, boshqa hech narsa yozma."},
                       {"role": "user", "content": "Mavzu: " + THEMES[th][1]}])
        ls = [x.strip().strip('"«»-• ')[:70] for x in t.strip().splitlines() if x.strip()]
        if len(ls) >= 2: return ls[0], ls[1]
    except Exception: pass
    return THEMES[th][0] + " 💞", THEMES[th][0] + " 💞"


@dp.message(Command("juftlik"))
async def pair_cmd(m: Message):
    if m.from_user.id != OWNER: return
    p = (m.text or "").split(None, 1)
    th = p[1].strip().lower() if len(p) > 1 else "sevgi"
    th = auto_theme() if th == "avto" else th
    if th not in THEMES: return await m.answer("Bunday mavzu yo'q. /mavzu")
    await m.answer("⏳ Juft avatar va bio tayyorlanyapti...")
    try:
        ia, ib = await make_pair(th); ba, bb = await make_bios(th)
    except Exception as e:
        return await m.answer("Xato: %s" % getattr(e, "detail", type(e).__name__))
    PENDING["pair"] = (th, ba, ia, bb, ib)
    btn = lambda cd: InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="✅ Akkauntga qo'llash", callback_data=cd)]])
    await m.answer_photo(BufferedInputFile(ia, "a.jpg"), caption="%s | sizniki\nBio: %s" % (THEMES[th][0], ba),
                         reply_markup=btn("pa") if auto_enabled() else None)
    cap = "%s | juftingizniki\nBio: %s" % (THEMES[th][0], bb)
    if PARTNER:
        try:
            await bot.send_photo(PARTNER, BufferedInputFile(ib, "b.jpg"), caption=cap, reply_markup=btn("pb") if E("TG_SESSION2") else None)
        except Exception:
            await m.answer("Juftingizga yuborib bo'lmadi: u avval botni ochib /start bosishi kerak.")
    else:
        await m.answer_photo(BufferedInputFile(ib, "b.jpg"), caption=cap + "\n(PARTNER_ID qo'shsangiz, bot to'g'ridan-to'g'ri unga yuboradi)")


@dp.callback_query(F.data.in_({"pa", "pb"}))
async def pair_cb(c: CallbackQuery):
    pr = PENDING.get("pair")
    ok = (c.data == "pa" and c.from_user.id == OWNER) or (c.data == "pb" and PARTNER and c.from_user.id == PARTNER)
    if not (ok and pr): return await c.answer("Avval /juftlik yuboring", show_alert=True)
    th, ba, ia, bb, ib = pr
    bio, img, ses = (ba, ia, "TG_SESSION") if c.data == "pa" else (bb, ib, "TG_SESSION2")
    await c.answer("Qo'llanmoqda...")
    try:
        await apply_profile(bio, img, ses)
        await c.message.answer("✅ Profil yangilandi: %s" % THEMES[th][0])
    except Exception as e:
        await c.message.answer("Xato: %s" % getattr(e, "detail", "%s %s" % (type(e).__name__, str(e)[:100])))


async def style_loop():
    """AUTO_PROFILE=1 bo'lsa: mavsum/bayram o'zgarganda profilni o'zi yangilaydi (kuniga bir urinish)."""
    while True:
        await asyncio.sleep(1800)
        try:
            if E("AUTO_PROFILE") != "1" or not auto_enabled(): continue
            th = auto_theme(); last = kv("last_theme")
            if not last:  # baza tozalangan: faqat eslab qolamiz, rasm to'planib ketmasin
                q("INSERT OR REPLACE INTO kv VALUES('last_theme',?)", (th,)); continue
            key = th + time.strftime("%Y%m%d", time.gmtime(time.time() + TZH * 3600))
            if last == th or kv("try_key") == key or time.gmtime(time.time() + TZH * 3600).tm_hour < 9: continue
            q("INSERT OR REPLACE INTO kv VALUES('try_key',?)", (key,))
            if E("COUPLE_AUTO") == "1" and E("TG_SESSION2"):  # ikkalasiniki bir vaqtda, bir-biriga mos
                ia, ib = await make_pair(th); ba, bb = await make_bios(th)
                await apply_profile(ba, ia); await apply_profile(bb, ib, "TG_SESSION2")
                q("INSERT OR REPLACE INTO kv VALUES('last_theme',?)", (th,))
                for uid, b in ((OWNER, ba), (PARTNER, bb)):
                    if uid:
                        try: await bot.send_message(uid, "💞 Juft profil yangilandi: %s\n%s" % (THEMES[th][0], b))
                        except Exception: pass
                continue
            bio = await make_bio(th); img = await make_image(th)
            await apply_profile(bio, img)
            q("INSERT OR REPLACE INTO kv VALUES('last_theme',?)", (th,))
            await bot.send_message(OWNER, "🎨 Profil yangilandi: %s\n%s" % (THEMES[th][0], bio))
        except Exception as e:
            await log("Profil xato: %s" % type(e).__name__)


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
    tasks = [asyncio.create_task(reminders()), asyncio.create_task(style_loop())]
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
