#!/usr/bin/env python3
import argparse, json, os, random, signal, sys, time
from datetime import datetime, timedelta, timezone

# ---------------------------
# Optional imports with fallback
# ---------------------------
USE_CONFLUENT = False
KafkaProducer = None
KafkaErrors = ()

try:
    from confluent_kafka import Producer as ConfluentProducer
    USE_CONFLUENT = True
except Exception:
    pass

if not USE_CONFLUENT:
    try:
        from kafka import KafkaProducer as KPythonProducer
        from kafka.errors import KafkaError as KPythonError
        KafkaErrors = (KPythonError,)
        KafkaProducer = "kafka-python"
    except Exception:
        KafkaProducer = None


# ---------------------------
# Helpers
# ---------------------------
def now_iso(offset_secs=0):
    """Return ISO 8601 timestamp in UTC, with optional offset (supports late/out-of-order)."""
    t = datetime.now(timezone.utc) + timedelta(seconds=offset_secs)
    return t.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def weighted_choice(items_with_weights):
    items, weights = zip(*items_with_weights)
    return random.choices(items, weights=weights, k=1)[0]


def make_key(user_id):
    return str(user_id).encode("utf-8")


def to_bytes(d):
    return json.dumps(d, separators=(",", ":")).encode("utf-8")


# ---------------------------
# Catalog / URLs
# ---------------------------
DEFAULT_CATALOG = [
    # product_id, category, base_price
    ("sku-1001", "electronics", 129.99),
    ("sku-1002", "electronics", 79.99),
    ("sku-2001", "apparel", 39.50),
    ("sku-2002", "apparel", 49.50),
    ("sku-3001", "books", 9.99),
    ("sku-3003", "books", 17.99),
    ("sku-4004", "electronics", 229.00),
    ("sku-5005", "home", 24.99),
]

NON_PRODUCT_URLS = [
    "/home",
    "/search",
    "/cart",
    "/checkout",
    "/offers/books",
    "/support/returns",
    "/help",
    "/account",
]

# power-law popularity skew (higher weight => more popular)
PRODUCT_POP_WEIGHTS = {
    "sku-1001": 10,
    "sku-2002": 8,
    "sku-3003": 7,
    "sku-4004": 5,
    "sku-1002": 4,
    "sku-2001": 3,
    "sku-5005": 2,
    "sku-3001": 2,
}

# ---------------------------
# Session Model (Markov-ish)
# ---------------------------
def gen_session_events(user_id, q_view=0.75, q_add=0.35, q_purchase=0.60, allow_browse_only=True):
    """
    Generate a short session path:
      view product -> maybe add_to_cart -> maybe purchase
      also mixes in non-product views.
    Probabilities tune funnel depth; this function yields dict events.
    """
    events = []

    # some non-product browsing at the start
    if random.random() < 0.6:
        events.append({
            "event_time": now_iso(),
            "user_id": user_id,
            "url": random.choice(NON_PRODUCT_URLS),
            "event_type": "view"
        })

    # pick a product with skew
    sku, category, price = weighted_choice(
        [((pid, cat, p), PRODUCT_POP_WEIGHTS.get(pid, 1)) for (pid, cat, p) in DEFAULT_CATALOG]
    )
    product_url = f"/p/{sku}"

    # product view(s)
    n_views = 1 if random.random() < 0.7 else random.randint(2, 3)
    for _ in range(n_views):
        events.append({
            "event_time": now_iso(),
            "user_id": user_id,
            "url": product_url,
            "event_type": "view",
            "product_id": sku,
            "category": category
        })
        # dwell a bit
        time.sleep(random.uniform(0.05, 0.2))

    # maybe add_to_cart
    if random.random() < q_add:
        events.append({
            "event_time": now_iso(),
            "user_id": user_id,
            "url": product_url,
            "event_type": "add_to_cart",
            "product_id": sku,
            "category": category
        })
        time.sleep(random.uniform(0.05, 0.2))

        # maybe go to cart / checkout views
        if random.random() < 0.8:
            events.append({"event_time": now_iso(), "user_id": user_id, "url": "/cart", "event_type": "view"})
        if random.random() < 0.6:
            events.append({"event_time": now_iso(), "user_id": user_id, "url": "/checkout", "event_type": "view"})

        # maybe purchase
        if random.random() < q_purchase:
            # price variance (simulate discounts / variants)
            final_price = round(price * random.uniform(0.9, 1.1), 2)
            events.append({
                "event_time": now_iso(),
                "user_id": user_id,
                "url": product_url,
                "event_type": "purchase",
                "product_id": sku,
                "category": category,
                "price": final_price
            })
        # else -> cart abandonment
    else:
        # browsing-only branch
        if allow_browse_only and random.random() < 0.5:
            events.append({
                "event_time": now_iso(),
                "user_id": user_id,
                "url": random.choice(NON_PRODUCT_URLS),
                "event_type": "view"
            })

    return events


# ---------------------------
# Producer wrappers
# ---------------------------
def make_confluent_producer(bootstrap, acks="1", linger_ms=20, batch_kb=64):
    conf = {
        "bootstrap.servers": bootstrap,
        "acks": acks,
        "linger.ms": linger_ms,
        "batch.size": batch_kb * 1024,
        "enable.idempotence": False,  # can enable if you need idempotent producer in Kafka >= 0.11
    }
    return ConfluentProducer(conf)


def make_kpython_producer(bootstrap, linger_ms=20, batch_kb=64):
    return KPythonProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: v,
        key_serializer=lambda k: k,
        linger_ms=linger_ms,
        batch_size=batch_kb * 1024,
        acks="1",
        retries=3,
        max_in_flight_requests_per_connection=1,
    )


# ---------------------------
# Main loop
# ---------------------------
RUNNING = True
def _stop(signum, frame):
    global RUNNING
    RUNNING = False
signal.signal(signal.SIGINT, _stop)
signal.signal(signal.SIGTERM, _stop)


def main():
    ap = argparse.ArgumentParser(description="Live E-commerce Clickstream Producer")
    ap.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    ap.add_argument("--topic", default="clickstream_demo", help="Kafka topic")
    ap.add_argument("--users", type=int, default=50, help="Distinct users in the pool")
    ap.add_argument("--rps", type=float, default=10.0, help="Average events per second overall")
    ap.add_argument("--late_pct", type=float, default=0.02, help="Fraction of events that are late/out-of-order")
    ap.add_argument("--late_seconds", type=int, default=60, help="Max lateness in seconds for late events")
    ap.add_argument("--spike_every", type=int, default=0, help="Seconds between simulated traffic spikes (0=off)")
    ap.add_argument("--spike_factor", type=float, default=3.0, help="Multiplier during spikes")
    ap.add_argument("--use_confluent", action="store_true", help="Force confluent-kafka if available")
    args = ap.parse_args()

    # Choose backend
    backend = None
    prod = None
    if USE_CONFLUENT or args.use_confluent:
        if not USE_CONFLUENT:
            print("confluent-kafka not available; falling back to kafka-python")
        else:
            prod = make_confluent_producer(args.bootstrap)
            backend = "confluent-kafka"
    if prod is None:
        if KafkaProducer == "kafka-python":
            prod = make_kpython_producer(args.bootstrap)
            backend = "kafka-python"
        else:
            print("ERROR: No Kafka client available. Install either 'confluent-kafka' or 'kafka-python'.")
            sys.exit(2)

    print(f"[producer] backend={backend} bootstrap={args.bootstrap} topic={args.topic}")
    user_pool = [f"user_{i:04d}" for i in range(1, args.users + 1)]

    # Poisson-like schedule via inter-arrival exponential distribution
    # We generate small sessions; each session yields 2–7 events on average.
    last_spike_ts = time.time()
    event_budget = 0.0

    def maybe_late_offset():
        if random.random() < args.late_pct:
            return -random.randint(1, max(1, args.late_seconds))
        return 0

    def send_record(key_b, val_b):
        if backend == "confluent-kafka":
            prod.produce(args.topic, value=val_b, key=key_b)
            prod.poll(0)
        else:
            try:
                prod.send(args.topic, key=key_b, value=val_b)
            except KafkaErrors as e:
                print(f"[warn] send error: {e}")

    try:
        while RUNNING:
            # base rate
            target_rps = args.rps

            # spike mode
            if args.spike_every and (time.time() - last_spike_ts >= args.spike_every):
                target_rps *= args.spike_factor
                if random.random() < 0.1:
                    # short burst
                    burst_for = random.uniform(2, 5)
                    until = time.time() + burst_for
                    print(f"[spike] starting burst for {burst_for:.1f}s at ~{target_rps:.1f} eps")
                    while RUNNING and time.time() < until:
                        # emit a session
                        user_id = random.choice(user_pool)
                        for ev in gen_session_events(user_id):
                            # late / out-of-order injection
                            offs = maybe_late_offset()
                            ev["event_time"] = now_iso(offs)
                            key_b = make_key(user_id)
                            val_b = to_bytes(ev)
                            send_record(key_b, val_b)
                        # slight gap to avoid CPU burn
                        time.sleep(0.01)
                last_spike_ts = time.time()

            # event_budget accrues at target_rps
            event_budget += target_rps * 0.1  # tick = 100ms
            # produce sessions until we consume budget
            while event_budget >= 1.0 and RUNNING:
                user_id = random.choice(user_pool)
                session = gen_session_events(user_id)
                for ev in session:
                    # inject lateness
                    offs = maybe_late_offset()
                    ev["event_time"] = now_iso(offs)
                    # ensure price only on purchase
                    if ev.get("event_type") != "purchase":
                        ev.pop("price", None)
                    # produce
                    key_b = make_key(user_id)
                    val_b = to_bytes(ev)
                    send_record(key_b, val_b)
                event_budget -= max(1, len(session)) * 0.5  # consume ~session-size/2 budget to keep RPS near target

            time.sleep(0.1)

    finally:
        try:
            if backend == "confluent-kafka":
                prod.flush(5)
            else:
                prod.flush()
        except Exception:
            pass
        print("\n[producer] stopped gracefully")


if __name__ == "__main__":
    main()