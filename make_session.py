# Telefoningizda (Termux): pip install telethon  ->  python make_session.py
# API ID va HASH: my.telegram.org -> API development tools
from telethon.sync import TelegramClient
from telethon.sessions import StringSession

api_id = int(input("API ID: ").strip())
api_hash = input("API HASH: ").strip()
with TelegramClient(StringSession(), api_id, api_hash) as c:  # telefon raqam va Telegram'ga kelgan kodni so'raydi
    print("\nTG_SESSION =", c.session.save())
    print("DIQQAT: bu qator akkauntingizga to'liq kirish beradi. Hech kimga bermang, GitHub'ga qo'ymang.")
