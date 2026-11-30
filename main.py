import os
import json
import asyncio
from aiohttp import web
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import DocumentAttributeVideo
from telethon.errors import FloodWaitError

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION_STRING = os.environ["SESSION_STRING"]
SOURCES = [s.strip() for s in os.environ["SOURCE_CHATS"].split(",") if s.strip()]
DESTINATION = os.environ["DEST_CHAT"].strip()
PORT = int(os.environ.get("PORT", "10000"))

DONE_FILE = "done.json"
STATUS = {"sent": 0, "state": "starting"}


def load_done():
    if os.path.exists(DONE_FILE):
        try:
            with open(DONE_FILE, "r") as f:
                return set(json.load(f))
        except Exception:
            return set()
    return set()


def save_done(done):
    with open(DONE_FILE, "w") as f:
        json.dump(list(done), f)


def parse(chat):
    chat = chat.strip()
    if chat.lstrip("-").isdigit():
        return int(chat)
    return chat


def is_video(msg):
    if not msg.document:
        return False
    for attr in msg.document.attributes:
        if isinstance(attr, DocumentAttributeVideo):
            return True
    return False


async def transfer(client, source_name, source, dest, done):
    count = 0
    async for msg in client.iter_messages(source, reverse=True):
        if not is_video(msg):
            continue

        key = f"{source.id}:{msg.id}"
        if key in done:
            continue

        while True:
            try:
                await client.send_file(dest, msg.media, caption=msg.text or "")
                done.add(key)
                save_done(done)
                count += 1
                STATUS["sent"] += 1
                print(f"{source_name}: {count} videos sent", flush=True)
                await asyncio.sleep(3)
                break
            except FloodWaitError as e:
                print(f"Flood wait {e.seconds} seconds", flush=True)
                await asyncio.sleep(e.seconds + 5)
            except Exception as e:
                print(f"Skipped message {msg.id}: {e}", flush=True)
                break

    print(f"Done with {source_name}, total {count}", flush=True)


async def worker():
    client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
    await client.start()
    dest = await client.get_entity(parse(DESTINATION))
    done = load_done()
    STATUS["state"] = "running"

    for src in SOURCES:
        try:
            source = await client.get_entity(parse(src))
        except Exception as e:
            print(f"Cannot open {src}: {e}", flush=True)
            continue
        await transfer(client, src, source, dest, done)

    STATUS["state"] = "finished"
    print("All transfers finished. You can suspend this service now.", flush=True)


async def handle(request):
    return web.Response(text=f"State: {STATUS['state']}, videos sent: {STATUS['sent']}")


async def main():
    app = web.Application()
    app.router.add_get("/", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    print(f"Web server running on port {PORT}", flush=True)

    asyncio.create_task(worker())
    while True:
        await asyncio.sleep(3600)


if __name__ == "__main__":
    asyncio.run(main())
