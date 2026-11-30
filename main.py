
import os
import json
import asyncio
from aiohttp import web
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import (
    DocumentAttributeVideo,
    InputMessagesFilterVideo
)
from telethon.errors import FloodWaitError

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

BATCH_SIZE = 50
DONE_FILE = "done.json"

STATUS = {
    "sent": 0,
    "skipped": 0,
    "failed": 0,
    "state": "starting"
}


def load_done():
    if os.path.exists(DONE_FILE):
        try:
            with open(DONE_FILE, "r") as f:
                return set(json.load(f))
        except Exception:
            pass
    return set()


def save_done(done):
    temp = DONE_FILE + ".tmp"
    with open(temp, "w") as f:
        json.dump(list(done), f)
    os.replace(temp, DONE_FILE)


def parse(chat):
    chat = chat.strip()
    if chat.lstrip("-").isdigit():
        return int(chat)
    return chat


def is_video(msg):
    if not msg.document:
        return False

    return any(
        isinstance(attr, DocumentAttributeVideo)
        for attr in msg.document.attributes
    )


async def wait_flood(e):
    seconds = e.seconds + 5
    print(f"Telegram FloodWait: {seconds} seconds", flush=True)
    await asyncio.sleep(seconds)


async def send_batch(client, dest, source, batch, done):

    while True:
        try:
            result = await client.forward_messages(
                dest,
                batch,
                drop_author=True
            )

            if not isinstance(result, (list, tuple)):
                result = [result]

            for i, msg in enumerate(batch):
                key = f"{source.id}:{msg.id}"
                done.add(key)

                sent_msg = result[i] if i < len(result) else None

                if sent_msg is None:
                    STATUS["skipped"] += 1
                else:
                    STATUS["sent"] += 1

            save_done(done)

            print(
                f"Batch completed | Sent: {STATUS['sent']}",
                flush=True
            )
            return

        except FloodWaitError as e:
            await wait_flood(e)

        except Exception as e:
            print(f"Batch fallback: {e}", flush=True)

            # If a batch fails, retry messages individually.
            for msg in batch:
                key = f"{source.id}:{msg.id}"

                while True:
                    try:
                        result = await client.forward_messages(
                            dest,
                            msg,
                            drop_author=True
                        )

                        if isinstance(result, (list, tuple)):
                            result = result[0] if result else None

                        if result is None:
                            STATUS["skipped"] += 1
                        else:
                            STATUS["sent"] += 1

                        done.add(key)
                        save_done(done)
                        break

                    except FloodWaitError as wait_error:
                        await wait_flood(wait_error)

                    except Exception as error:
                        STATUS["failed"] += 1
                        print(
                            f"Failed message {msg.id}: {error}",
                            flush=True
                        )
                        break

            return


async def transfer(client, source_name, source, dest, done):

    batch = []

    print(f"Starting: {source_name}", flush=True)

    async for msg in client.iter_messages(
        source,
        reverse=True,
        filter=InputMessagesFilterVideo,
        wait_time=1
    ):

        if not is_video(msg):
            continue

        key = f"{source.id}:{msg.id}"

        if key in done:
            continue

        batch.append(msg)

        if len(batch) >= BATCH_SIZE:
            await send_batch(
                client, dest, source, batch, done
            )
            batch.clear()

    if batch:
        await send_batch(
            client, dest, source, batch, done
        )

    print(
        f"Finished {source_name} | "
        f"Total sent: {STATUS['sent']}",
        flush=True
    )


async def worker():

    client = TelegramClient(
        StringSession(SESSION_STRING),
        API_ID,
        API_HASH
    )

    try:
        await client.start()

        dest = await client.get_entity(
            parse(DESTINATION)
        )

        done = load_done()

        STATUS["sent"] = len(done)
        STATUS["state"] = "running"

        for src in SOURCES:

            try:
                source = await client.get_entity(parse(src))

                await transfer(
                    client,
                    src,
                    source,
                    dest,
                    done
                )

            except Exception as e:
                print(f"Source error {src}: {e}", flush=True)

        STATUS["state"] = "finished"

        print("ALL TRANSFERS COMPLETED", flush=True)

    except Exception as e:
        STATUS["state"] = "error"
        print(f"Worker error: {e}", flush=True)

    finally:
        await client.disconnect()


async def handle(request):

    return web.json_response({
        "state": STATUS["state"],
        "videos_sent": STATUS["sent"],
        "skipped": STATUS["skipped"],
        "failed": STATUS["failed"]
    })


async def main():

    app = web.Application()
    app.router.add_get("/", handle)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(
        runner,
        "0.0.0.0",
        PORT
    )

    await site.start()

    print("Web server started", flush=True)

    asyncio.create_task(worker())

    while True:
        await asyncio.sleep(3600)


if __name__ == "__main__":
    asyncio.run(main())
