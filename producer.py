"""Générateur de commandes FastFood.ma.

Deux modes :

* ``--mode file --n 50000`` : historique JSONL pour les Parties 2 à 4. Ce mode est
  inchangé depuis le Jalon 1 (même graine, mêmes données).
* ``--mode kafka --rate 20`` : flux temps réel publié dans le topic Kafka ``orders``
  pour les Parties 5 et 6. Chaque commande suit un cycle de vie
  CREATED -> PICKED_UP -> DELIVERED, ou CREATED -> CANCELLED. Le générateur
  simule environ 5 % d'événements en retard (jusqu'à 15 minutes : le message est
  retenu puis envoyé avec son ``event_time`` d'origine) et environ 2 % de doublons
  (même ``order_id`` et même ``status``, renvoi du même message).
"""

import argparse
import heapq
import itertools
import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path


# --------------------------------------------------------------------------- #
# Mode fichier (Jalon 1) : ne pas modifier, les résultats du rapport en dépendent.
# --------------------------------------------------------------------------- #
CITIES = (
    "Casablanca",
    "Rabat",
    "Marrakech",
    "Fes",
    "Tanger",
    "Agadir",
)
STATUSES = ("DELIVERED", "CANCELLED", "PREPARING", "PENDING")
STATUS_WEIGHTS = (0.78, 0.08, 0.08, 0.06)


def build_order(index: int, rng: random.Random, start_time: datetime) -> dict:
    city = rng.choice(CITIES)
    event_time = start_time + timedelta(seconds=rng.randrange(30 * 24 * 60 * 60))
    return {
        "order_id": f"ORD-{index:07d}",
        "restaurant_id": f"R-{rng.randint(1, 200):03d}",
        "customer_id": f"C-{rng.randint(1, 10000):05d}",
        "city": city,
        "status": rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
        "amount_mad": round(rng.uniform(25, 500), 2),
        "items_count": rng.randint(1, 8),
        "distance_km": round(rng.uniform(0.2, 15), 1),
        "courier_id": f"L-{city[:3].upper()}-{rng.randint(1, 50):02d}",
        "event_time": event_time.isoformat().replace("+00:00", "Z"),
    }


def run_file_mode(n: int) -> None:
    output_path = Path(__file__).resolve().parent / "data" / "orders_history.jsonl"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(20261115)
    start_time = datetime(2026, 10, 1, tzinfo=timezone.utc)

    with output_path.open("w", encoding="utf-8", newline="\n") as output_file:
        for index in range(1, n + 1):
            order = build_order(index, rng, start_time)
            output_file.write(json.dumps(order, separators=(",", ":")) + "\n")

    print(f"Generated {n} orders in {output_path}")


# --------------------------------------------------------------------------- #
# Mode Kafka (Jalon 2)
# --------------------------------------------------------------------------- #
STREAM_CITIES = ("Casablanca", "Rabat", "Marrakech", "Tanger")
COURIERS_PER_CITY = 6
CANCEL_RATIO = 0.10


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


class Courier:
    """Livreur qui alterne des périodes de travail et de pause.

    Les pauses (plus de 5 minutes) ferment les fenêtres de session de la Partie 6.
    """

    def __init__(self, courier_id: str, rng: random.Random, now: float):
        self.courier_id = courier_id
        self.rng = rng
        self.active = rng.random() < 0.6
        self.toggle_at = now + self._period()

    def _period(self) -> float:
        if self.active:
            return self.rng.uniform(3 * 60, 8 * 60)
        return self.rng.uniform(6 * 60, 10 * 60)

    def refresh(self, now: float) -> None:
        while now >= self.toggle_at:
            self.active = not self.active
            self.toggle_at += self._period()


class KafkaOrderSimulator:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.rng = random.Random(args.seed)
        self.sequence = itertools.count(1)
        self.tiebreak = itertools.count()
        start = time.time()
        self.couriers = {
            city: [
                Courier(f"L-{city[:3].upper()}-{number:02d}", self.rng, start)
                for number in range(1, COURIERS_PER_CITY + 1)
            ]
            for city in STREAM_CITIES
        }
        # (heure prévue, ordre, événement) : prochaines étapes des commandes en cours
        self.lifecycle: list = []
        # (heure d'envoi, ordre, événement, retard prévu) : événements retenus
        self.delayed: list = []
        self.stats = {"sent": 0, "created": 0, "late": 0, "duplicates": 0}

    # -- génération ----------------------------------------------------------
    def pick_courier(self, city: str, now: float) -> str:
        couriers = self.couriers[city]
        for courier in couriers:
            courier.refresh(now)
        active = [courier for courier in couriers if courier.active]
        if not active:
            chosen = self.rng.choice(couriers)
            chosen.active = True
            chosen.toggle_at = now + self.rng.uniform(3 * 60, 8 * 60)
            active = [chosen]
        return self.rng.choice(active).courier_id

    def new_order(self, now: float) -> dict:
        city = self.rng.choice(STREAM_CITIES)
        order = {
            "order_id": f"ORD-{self.args.run_id}{next(self.sequence):06d}",
            "restaurant_id": f"R-{self.rng.randint(1, 200):03d}",
            "customer_id": f"C-{self.rng.randint(1, 10000):05d}",
            "city": city,
            "status": "CREATED",
            "amount_mad": round(self.rng.uniform(25, 500), 2),
            "items_count": self.rng.randint(1, 8),
            "distance_km": round(self.rng.uniform(0.2, 15), 1),
            "courier_id": self.pick_courier(city, now),
            "event_time": iso(utc_now()),
        }
        self.stats["created"] += 1
        if self.rng.random() < CANCEL_RATIO:
            self.schedule(now + self.rng.uniform(10, 60), order, "CANCELLED")
        else:
            self.schedule(now + self.rng.uniform(20, 90), order, "PICKED_UP")
        return order

    def schedule(self, at: float, order: dict, status: str) -> None:
        heapq.heappush(self.lifecycle, (at, next(self.tiebreak), dict(order, status=status)))

    def next_event(self, now: float) -> dict:
        if self.lifecycle and self.lifecycle[0][0] <= now:
            _, _, event = heapq.heappop(self.lifecycle)
            event["event_time"] = iso(utc_now())
            if event["status"] == "PICKED_UP":
                self.schedule(now + self.rng.uniform(60, 240), event, "DELIVERED")
            return event
        return self.new_order(now)

    # -- envoi ---------------------------------------------------------------
    def send(self, producer, event: dict, tag: str = "") -> None:
        producer.send(
            self.args.topic,
            key=event["order_id"].encode("utf-8"),
            value=json.dumps(event, separators=(",", ":")).encode("utf-8"),
        )
        self.stats["sent"] += 1
        if tag:
            print(tag, flush=True)

    def emit(self, producer, now: float) -> None:
        # 1) les événements retenus dont l'heure d'envoi est arrivée (retards)
        if self.delayed and self.delayed[0][0] <= now:
            _, _, event, delay_s = heapq.heappop(self.delayed)
            self.stats["late"] += 1
            self.send(
                producer,
                event,
                f"[RETARD] {event['order_id']} {event['status']:<9} "
                f"event_time={event['event_time']} arrive avec {delay_s / 60:.1f} min de retard",
            )
            return

        event = self.next_event(now)

        # 2) environ 5 % d'événements retenus (livreur hors réseau), envoyés plus tard
        if self.rng.random() < self.args.late_ratio:
            delay_s = self.rng.uniform(60, self.args.max_late_min * 60)
            heapq.heappush(self.delayed, (now + delay_s, next(self.tiebreak), event, delay_s))
            return

        self.send(producer, event)

        # 3) environ 2 % de doublons : même message renvoyé (même order_id et status)
        if self.rng.random() < self.args.dup_ratio:
            self.stats["duplicates"] += 1
            self.send(
                producer,
                event,
                f"[DOUBLON] {event['order_id']} {event['status']:<9} event_time={event['event_time']}",
            )


def run_kafka_mode(args: argparse.Namespace) -> None:
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit(
            "Le paquet kafka-python est requis : pip install kafka-python, "
            "ou utiliser le service Docker : docker compose run --rm producer --mode kafka --rate 20"
        )

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        acks="all",
        linger_ms=20,
        retries=5,
    )
    simulator = KafkaOrderSimulator(args)
    stop = {"requested": False}

    def request_stop(signum, frame):
        stop["requested"] = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    interval = 1.0 / args.rate
    started = time.time()
    next_tick = started
    last_report = started
    print(
        f"Production vers {args.bootstrap} / topic '{args.topic}' à {args.rate} événements/s "
        f"(retards ~{args.late_ratio:.0%}, doublons ~{args.dup_ratio:.0%}). Ctrl+C pour arrêter.",
        flush=True,
    )
    try:
        while not stop["requested"]:
            now = time.time()
            if args.duration and now - started >= args.duration:
                break
            if now < next_tick:
                time.sleep(min(next_tick - now, 0.05))
                continue
            simulator.emit(producer, now)
            next_tick += interval
            if now - last_report >= 10:
                s = simulator.stats
                print(
                    f"[STATS] envoyés={s['sent']} commandes={s['created']} retards={s['late']} "
                    f"doublons={s['duplicates']} en_attente_retard={len(simulator.delayed)}",
                    flush=True,
                )
                last_report = now
    finally:
        producer.flush()
        producer.close()
        s = simulator.stats
        print(
            f"Arrêt : {s['sent']} messages envoyés, {s['created']} commandes, "
            f"{s['late']} retards, {s['duplicates']} doublons.",
            flush=True,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Générateur de commandes FastFood.ma.")
    parser.add_argument("--mode", choices=("file", "kafka"), required=True)
    parser.add_argument("--n", type=int, help="Mode file : nombre de commandes à générer.")
    parser.add_argument("--rate", type=float, default=20.0, help="Mode kafka : événements par seconde.")
    parser.add_argument(
        "--bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"),
        help="Mode kafka : serveurs Kafka (défaut : $KAFKA_BOOTSTRAP ou localhost:29092).",
    )
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--duration", type=float, default=0, help="Mode kafka : durée en secondes (0 = sans fin).")
    parser.add_argument("--late-ratio", type=float, default=0.05)
    parser.add_argument("--dup-ratio", type=float, default=0.02)
    parser.add_argument("--max-late-min", type=float, default=15.0)
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    if args.mode == "file":
        if args.n is None or args.n <= 0:
            parser.error("--mode file exige --n positif")
        run_file_mode(args.n)
        return

    if args.rate <= 0:
        parser.error("--rate doit être positif")
    # Préfixe propre à chaque lancement : les order_id restent uniques entre deux exécutions.
    args.run_id = datetime.now(timezone.utc).strftime("%d%H%M") + "-"
    run_kafka_mode(args)


if __name__ == "__main__":
    main()
