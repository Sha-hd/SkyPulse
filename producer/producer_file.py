import asyncio
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import websockets

JETSTREAM_URL = "wss://jetstream2.us-east.bsky.network/subscribe"

STAGING_DIR = Path("/app/data/staging")
LOG_DIR = Path("/app/data/logs")

MAX_FILE_SIZE = 64 * 1024 * 1024  # 64 MB
MAX_FILE_AGE = 300  # 5 minutes


def create_file():
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    unique_id = uuid.uuid4().hex[:8]

    filename = f"bsky-{timestamp}-{unique_id}"

    temp_path = STAGING_DIR / f"{filename}.tmp"
    final_path = LOG_DIR / f"{filename}.log"

    file = open(temp_path, "w", encoding="utf-8")

    print(f"Created staging file: {temp_path}")

    return file, temp_path, final_path, datetime.now().timestamp(), 0


def finalize_file(file, temp_path, final_path):
    if file is None:
        return

    file.flush()
    file.close()

    if temp_path.exists() and temp_path.stat().st_size > 0:
        os.replace(temp_path, final_path)
        print(f"Completed file: {final_path}")
    elif temp_path.exists():
        temp_path.unlink()


async def main():
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    while True:
        current_file = None
        temp_path = None
        final_path = None

        try:
            async with websockets.connect(
                JETSTREAM_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=10
            ) as websocket:

                print("Connected to Bluesky Jetstream!")

                while True:
                    message = await websocket.recv()
                    event = json.loads(message)

                    line = json.dumps(
                        event,
                        ensure_ascii=False
                    ) + "\n"

                    line_size = len(line.encode("utf-8"))

                    now = datetime.now().timestamp()

                    if current_file is None:
                        (
                            current_file,
                            temp_path,
                            final_path,
                            file_started,
                            current_size
                        ) = create_file()

                    elif (
                        now - file_started >= MAX_FILE_AGE
                        or current_size + line_size > MAX_FILE_SIZE
                    ):
                        finalize_file(
                            current_file,
                            temp_path,
                            final_path
                        )

                        (
                            current_file,
                            temp_path,
                            final_path,
                            file_started,
                            current_size
                        ) = create_file()

                    current_file.write(line)
                    current_size += line_size

        except Exception:
            logging.exception("Connection or processing error")
            print("Reconnecting in 5 seconds...")

        finally:
            if current_file is not None:
                try:
                    finalize_file(
                        current_file,
                        temp_path,
                        final_path
                    )
                except Exception:
                    logging.exception("Could not finalize current file")

        await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
