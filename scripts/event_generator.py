"""Generador de transacciones sintéticas para el tópico raw-events.

Ejemplo:
    python scripts/event_generator.py --users 100 --rate 50 --duration 120

Incluye ráfagas de anomalías (montos 5-10x) y un porcentaje de eventos
que llegan tarde, para probar la tolerancia de retraso del stream-processor.
"""

import argparse
import json
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Generador de eventos sintéticos")
    p.add_argument("--bootstrap", default="localhost:19092", help="Brokers de Redpanda")
    p.add_argument("--topic", default="raw-events")
    p.add_argument("--users", type=int, default=100, help="Número de usuarios simulados")
    p.add_argument("--rate", type=float, default=50.0, help="Eventos por segundo")
    p.add_argument("--duration", type=float, default=60.0, help="Segundos de ejecución (0 = infinito)")
    p.add_argument("--late-ratio", type=float, default=0.02, help="Proporción de eventos tardíos")
    p.add_argument("--max-lateness", type=float, default=120.0, help="Retraso máximo en segundos")
    p.add_argument("--anomaly-ratio", type=float, default=0.01, help="Proporción de montos anómalos")
    p.add_argument("--seed", type=int, default=None)
    return p.parse_args()


def main() -> None:
    args = parse_args()
    rng = random.Random(args.seed)
    users = [f"user_{i:04d}" for i in range(args.users)]
    base_amount = {u: rng.lognormvariate(5.5, 0.6) for u in users}

    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 10})
    stop = False

    def handle_sigint(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, handle_sigint)

    sent = late = anomalies = 0
    errors = []

    def on_delivery(err, _msg):
        if err is not None:
            errors.append(err)

    start = time.monotonic()
    interval = 1.0 / args.rate
    next_send = start

    while not stop and (args.duration <= 0 or time.monotonic() - start < args.duration):
        user = rng.choice(users)
        amount = rng.gauss(base_amount[user], base_amount[user] * 0.25)
        if rng.random() < args.anomaly_ratio:
            amount *= rng.uniform(5, 10)
            anomalies += 1

        ts = datetime.now(timezone.utc)
        if rng.random() < args.late_ratio:
            ts -= timedelta(seconds=rng.uniform(1, args.max_lateness))
            late += 1

        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": user,
            "amount": round(max(amount, 1.0), 2),
            "event_timestamp": ts.isoformat().replace("+00:00", "Z"),
        }
        producer.produce(args.topic, key=user, value=json.dumps(event), on_delivery=on_delivery)
        producer.poll(0)
        sent += 1

        if sent % 1000 == 0:
            print(f"enviados={sent} tardios={late} anomalias={anomalies}")

        next_send += interval
        sleep = next_send - time.monotonic()
        if sleep > 0:
            time.sleep(sleep)

    producer.flush(10)
    print(f"Fin: enviados={sent} tardios={late} anomalias={anomalies} errores={len(errors)}")
    if errors:
        print(f"Primer error: {errors[0]}")


if __name__ == "__main__":
    main()