import asyncio, json, time
import websockets
from confluent_kafka import Producer

JETSTREAM = "wss://jetstream2.us-east.bsky.network/subscribe"
COLLECTIONS = ["app.bsky.feed.post"]
TOPIC = "bsky.posts"

producer = Producer({
    "bootstrap.servers": "localhost:29092",
    "acks": "all",
    "linger.ms": 50,
    "compression.type": "lz4",
    "enable.idempotence": True,
})

sent = 0
last_report_t = time.time()
last_report_n = 0

def on_delivery(err, msg):
    if err:
        print("delivery failed:", err)

def build_url(cursor):
    q = "&".join(f"wantedCollections={c}" for c in COLLECTIONS)
    url = f"{JETSTREAM}?{q}"
    if cursor:
        url += f"&cursor={cursor}"
    return url

def report():
    global last_report_t, last_report_n
    now = time.time()
    if now - last_report_t >= 5:
        rate = (sent - last_report_n) / (now - last_report_t)
        print(f"total={sent}  rate={rate:.0f} events/sec")
        last_report_t, last_report_n = now, sent

async def run():
    global sent
    cursor = None
    backoff = 1
    while True:
        try:
            c = cursor - 5_000_000 if cursor else None   # نرجع 5 ثواني لورا
            async with websockets.connect(build_url(c), max_size=None) as ws:
                print("connected, cursor =", c)
                backoff = 1
                async for raw in ws:
                    event = json.loads(raw)
                    cursor = event.get("time_us", cursor)
                    event["ingest_ts_ms"] = int(time.time() * 1000)

                    while True:
                        try:
                            producer.produce(
                                TOPIC,
                                key=event["did"].encode(),
                                value=json.dumps(event, ensure_ascii=False).encode(),
                                on_delivery=on_delivery,
                            )
                            break
                        except BufferError:
                            producer.poll(0.1)

                    producer.poll(0)
                    sent += 1
                    report()
        except Exception as e:
            print(f"connection error: {e!r}, retry in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

try:
    asyncio.run(run())
except KeyboardInterrupt:
    pass
finally:
    producer.flush(10)