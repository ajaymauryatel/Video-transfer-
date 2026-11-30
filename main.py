import os
import json
import asyncio
from aiohttp import web
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import (
    DocumentAttributeVideo,
    InputMessagesFilterVideo,
)
from telethon.errors import FloodWaitError, ChatForwardsRestrictedError

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION_STRING = os.environ["SESSION_STRING"]

SOURCES = [
    s.strip()
    for s in os.environ["SOURCE_CHATS"].split(",")
    if s.strip()
]
DESTINATION = os.environ["DEST_CHAT"].strip()
PORT = int(os.environ.get("PORT", "10000"))

BATCH_SIZE = 25
BATCH_DELAY_SECONDS = 1.5
DONE_FILE = os.environ.get("DONE_FILE", "done.json")

STATUS = {
    "sent": 0,
    "skipped": 0,
    "failed": 0,
    "state": "starting",
}

FILE_LOCK = asyncio.Lock()


def load_done() -> set[str]:
    if os.path.exists(DONE_FILE):
        try:
            with open(DONE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    return set(data)
        except Exception as e:
            print(f"Warning: could not read {DONE_FILE}: {e}", flush=True)
    return set()


async def save_done(done: set[str]) -> None:
    async with FILE_LOCK:
        temp = f"{DONE_FILE}.tmp"
        with open(temp, "w", encoding="utf-8") as f:
            json.dump(sorted(done), f)
        os.replace(temp, DONE_FILE)


def parse_chat(chat: str) -> int | str:
    chat = chat.strip()
    if chat.lstrip("-").isdigit():
        return int(chat)
    return chat


def is_video(msg) -> bool:
    if not getattr(msg, "document", None):
        return False
    return any(
        isinstance(attr, DocumentAttributeVideo)
        for attr in msg.document.attributes
    )


async def wait_flood(e: FloodWaitError) -> None:
    seconds = int(getattr(e, "seconds", 10)) + 5
    print(f"Telegram FloodWait: sleeping {seconds}s", flush=True)
    await asyncio.sleep(seconds)


async def forward_single(client: TelegramClient, dest, source, msg, done: set[str]) -> None:
    key = f"{source.id}:{msg.id}"
    while True:
        try:
            res = await client.forward_messages(dest, msg, drop_author=True)
            if isinstance(res, (list, tuple)):
                res = res[0] if res else None

            if res is None:
                STATUS["skipped"] += 1
            else:
                STATUS["sent"] += 1

            done.add(key)
            await save_done(done)
            return

        except FloodWaitError as e:
            await wait_flood(e)

        except ChatForwardsRestrictedError:
            STATUS["skipped"] += 1
            done.add(key)
            await save_done(done)
            print(f"Skipped restricted message {msg.id} from {source.id}", flush=True)
            return

        except Exception as e:
            STATUS["failed"] += 1
            print(f"Failed message {msg.id} from {source.id}: {e}", flush=True)
            return


async def send_batch(client: TelegramClient, dest, source, batch: list, done: set[str]) -> None:
    if not batch:
        return

    while True:
        try:
            res = await client.forward_messages(dest, batch, drop_author=True)
            res_list = res if isinstance(res, (list, tuple)) else ([res] if res else [])

            # If Telegram returned fewer items than sent (e.g. partial restriction/omission),
            # fall back to individual forwarding for exact per-message tracking.
            if len(res_list) != len(batch):
                for msg in batch:
                    await forward_single(client, dest, source, msg, done)
                return

            for msg, sent_msg in zip(batch, res_list):
                key = f"{source.id}:{msg.id}"
                if sent_msg is None:
                    STATUS["skipped"] += 1
                else:
                    STATUS["sent"] += 1
                done.add(key)

            await save_done(done)
            print(
                f"Batch done ({len(batch)}) | Sent: {STATUS['sent']} | "
                f"Skipped: {STATUS['skipped']} | Failed: {STATUS['failed']}",
                flush=True,
            )
            await asyncio.sleep(BATCH_DELAY_SECONDS)
            return

        except FloodWaitError as e:
            await wait_flood(e)

        except ChatForwardsRestrictedError:
            for msg in batch:
                await forward_single(client, dest, source, msg, done)
            return

        except Exception as e:
            print(f"Batch failed ({e}), retrying individually...", flush=True)
            for msg in batch:
                await forward_single(client, dest, source, msg, done)
            return


async def transfer(client: TelegramClient, source_name: str, source, dest, done: set[str]) -> None:
    batch = []
    print(f"Starting source: {source_name} ({source.id})", flush=True)

    async for msg in client.iter_messages(
        source,
        reverse=True,
        filter=InputMessagesFilterVideo,
        wait_time=1,
    ):
        if not is_video(msg):
            continue

        key = f"{source.id}:{msg.id}"
        if key in done:
            continue

        batch.append(msg)
        if len(batch) >= BATCH_SIZE:
            await send_batch(client, dest, source, batch, done)
            batch.clear()

    if batch:
        await send_batch(client, dest, source, batch, done)

    print(f"Finished source: {source_name} | Total sent: {STATUS['sent']}", flush=True)


async def worker() -> None:
    client = TelegramClient(
        StringSession(SESSION_STRING),
        API_ID,
        API_HASH,
    )

    try:
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError("Session is not authorized. Regenerate SESSION_STRING.")

        dest = await client.get_entity(parse_chat(DESTINATION))
        done = load_done()
        STATUS["state"] = "running"

        for src in SOURCES:
            try:
                source = await client.get_entity(parse_chat(src))
                await transfer(client, src, source, dest, done)
            except Exception as e:
                print(f"Source error {src}: {e}", flush=True)

        STATUS["state"] = "finished"
        print("ALL TRANSFERS COMPLETED", flush=True)

    except Exception as e:
        STATUS["state"] = "error"
        print(f"Worker error: {e}", flush=True)

    finally:
        if client.is_connected():
            await client.disconnect()


async def handle_status(request: web.Request) -> web.Response:
    return web.json_response({
        "state": STATUS["state"],
        "videos_sent": STATUS["sent"],
        "skipped": STATUS["skipped"],
        "failed": STATUS["failed"],
    })


async def main() -> None:
    app = web.Application()
    app.router.add_get("/", handle_status)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    print(f"Web server listening on 0.0.0.0:{PORT}", flush=True)

    worker_task = asyncio.create_task(worker())

    try:
        await worker_task
        while True:
            await asyncio.sleep(3600)
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
    
