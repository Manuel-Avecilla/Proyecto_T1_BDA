#!/usr/bin/env python3
"""
Productor de eventos simulados de Waymo -> Kafka (usa Faker para generar los datos).

Simula una flota de robotaxis. Cada viaje recorre su ciclo de vida y genera
eventos coherentes entre los 5 topics:

    ride-requests      -> el pasajero pide un viaje
    ride-status        -> matched, vehicle_arriving, passenger_boarded, in_progress, completed / cancelled
    vehicle-telemetry  -> posición, velocidad, batería y sensores de cada vehículo
    safety-events      -> frenazos, obstáculos, sensores degradados, asistencia remota...
    payments           -> cobro al completar el viaje

Los nombres de campo coinciden con las columnas de postgres-init/01-init.sql.

Uso:
    python productor_waymo.py                      # 10 vehículos, indefinidamente
    python productor_waymo.py --vehicles 20 --duration 120
    python productor_waymo.py --dry-run            # imprime sin enviar a Kafka
"""
import argparse
import json
import math
import time
from collections import OrderedDict
from datetime import datetime

from faker import Faker

fake = Faker("en_US")

# ----------------------------------------------------------------- configuración
DEFAULT_BOOTSTRAP = "localhost:29092,localhost:39092,localhost:49092"

TOPICS = {
    "requests": "ride-requests",
    "status": "ride-status",
    "telemetry": "vehicle-telemetry",
    "safety": "safety-events",
    "payments": "payments",
}

CITIES = {
    "Phoenix":       (33.4484, -112.0740),
    "San Francisco": (37.7749, -122.4194),
    "Los Angeles":   (34.0522, -118.2437),
    "Austin":        (30.2672,  -97.7431),
}

# event_type: (severidades posibles, descripción)
SAFETY_TYPES = {
    "hard_brake":                  (["low", "medium"], "Frenada brusca por vehículo delante"),
    "obstacle_detected":           (["low", "medium", "high"], "Obstáculo detectado en la calzada"),
    "sensor_degraded":             (["medium", "high"], "Rendimiento de sensor degradado"),
    "remote_assistance_requested": (["medium"], "Solicitud de asistencia remota"),
    "disengagement":               (["high", "critical"], "Desconexión del piloto automático"),
}
# Probabilidades (deben sumar 1) para fake.random_element
SAFETY_PROBS = OrderedDict([
    ("hard_brake", 0.40), ("obstacle_detected", 0.30), ("sensor_degraded", 0.15),
    ("remote_assistance_requested", 0.10), ("disengagement", 0.05),
])
PASSENGER_PROBS = OrderedDict([(1, 0.60), (2, 0.25), (3, 0.10), (4, 0.05)])
PAYMENT_STATUS_PROBS = OrderedDict([("approved", 0.94), ("declined", 0.04), ("refunded", 0.02)])

CANCEL_REASONS = ["rider_cancelled", "rider_no_show", "vehicle_unavailable", "payment_issue"]
PAY_METHODS = ["card", "apple_pay", "google_pay", "wallet"]


# ----------------------------------------------------------------- utilidades
def now_ts() -> str:
    """Formato compatible con TIMESTAMP de Postgres."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def new_id(prefix: str) -> str:
    return f"{prefix}-{fake.hexify('^^^^^^^^^^^^', upper=False)}"


def rnd(low: float, high: float) -> float:
    """Número decimal aleatorio entre low y high."""
    return fake.pyfloat(min_value=low, max_value=high)


def jitter(value: float, amount: float) -> float:
    return value + rnd(-amount, amount)


def chance(percent: float) -> bool:
    """True con una probabilidad de 'percent' %."""
    return fake.pyfloat(min_value=0, max_value=100) < percent


# ----------------------------------------------------------------- modelo
class Vehicle:
    def __init__(self, idx: int):
        self.vehicle_id = f"WMO-{idx:03d}"
        self.city = fake.random_element(list(CITIES))
        lat, lon = CITIES[self.city]
        self.lat, self.lon = jitter(lat, 0.03), jitter(lon, 0.03)
        self.heading = fake.random_int(0, 359)
        self.speed = 0.0
        self.battery = rnd(40, 100)
        self.ride = None  # viaje activo (dict) o None
        self.mode = "autonomous"
        self.sensors = {"lidar": True, "camera": True, "radar": True}

    def step(self, dt: float):
        """Mueve el vehículo y gasta batería."""
        stage = self.ride["stage"] if self.ride else None
        if stage in ("matched", "passenger_boarded"):
            self.speed = 0.0
        elif stage in ("vehicle_arriving", "in_progress"):
            self.speed = max(20.0, min(80.0, jitter(self.speed, 8)))
        else:
            self.speed = max(0.0, min(30.0, jitter(self.speed or 15, 8)))

        self.heading = int(self.heading + rnd(-10, 10)) % 360
        dist_km = self.speed * dt / 3600
        self.lat += dist_km / 111.0 * math.cos(math.radians(self.heading))
        self.lon += dist_km / 111.0 * math.sin(math.radians(self.heading)) / max(
            0.2, math.cos(math.radians(self.lat)))

        self.battery = max(5.0, self.battery - 0.02 * dt * (1 + self.speed / 60))
        if self.battery <= 10 and not self.ride:
            self.battery = rnd(80, 100)  # simula carga en depósito


# ----------------------------------------------------------------- productor
class Emitter:
    def __init__(self, bootstrap: str, dry_run: bool, corrupt_rate: float = 2.0):
        if not 0 <= corrupt_rate <= 100:
            raise ValueError("corrupt_rate debe estar entre 0 y 100")
        self.dry_run = dry_run
        self.corrupt_rate = corrupt_rate
        self.sent = 0
        self.valid = 0
        self.corrupted = 0
        self.errors = 0
        self.producer = None
        if not dry_run:
            from confluent_kafka import Producer
            self.producer = Producer({
                "bootstrap.servers": bootstrap,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 20,
                "compression.type": "lz4",
            })

    def _on_delivery(self, err, msg):
        if err is not None:
            self.errors += 1
            print(f"[ERROR] entrega fallida en {msg.topic()}: {err}")

    def send(self, topic: str, key: str, payload: dict):
        value = json.dumps(payload, ensure_ascii=False)
        self.sent += 1

        # Corrompe aleatoriamente el porcentaje configurado de mensajes.
        # Se rompe la sintaxis JSON para que ValidateJson lo envíe a failure.
        if chance(self.corrupt_rate):
            value = value[:-1] + ', "campo_corrupto": }'
            self.corrupted += 1
            status = "CORRUPTO"
        else:
            self.valid += 1
            status = "VALIDO"

        if self.dry_run:
            print(f"{topic:18s} | {key:14s} | {status:9s} | {value}")
            return
        self.producer.produce(topic, key=key, value=value, on_delivery=self._on_delivery)
        self.producer.poll(0)

    def close(self):
        if self.producer:
            self.producer.flush(10)


# ----------------------------------------------------------------- eventos
def emit_request(em: Emitter, rider_id: str, city: str, request_id: str) -> dict:
    lat, lon = CITIES[city]
    p_lat, p_lon = jitter(lat, 0.03), jitter(lon, 0.03)
    d_lat, d_lon = jitter(p_lat, 0.04), jitter(p_lon, 0.04)
    dist_km = math.hypot((d_lat - p_lat) * 111, (d_lon - p_lon) * 90)
    event = {
        "request_id": request_id,
        "rider_id": rider_id,
        "city": city,
        "pickup_address": fake.street_address(),
        "pickup_lat": round(p_lat, 6),
        "pickup_lon": round(p_lon, 6),
        "dropoff_address": fake.street_address(),
        "dropoff_lat": round(d_lat, 6),
        "dropoff_lon": round(d_lon, 6),
        "passengers": fake.random_element(PASSENGER_PROBS),
        "estimated_fare": round(4.5 + dist_km * 2.1 + rnd(0, 3), 2),
        "requested_at": now_ts(),
    }
    em.send(TOPICS["requests"], rider_id, event)
    return event


def emit_status(em: Emitter, ride: dict, status: str, eta=None, cancel_reason=None):
    ride["stage"] = status
    em.send(TOPICS["status"], ride["ride_id"], {
        "event_id": new_id("evt"),
        "ride_id": ride["ride_id"],
        "request_id": ride["request_id"],
        "vehicle_id": ride["vehicle_id"],
        "status": status,
        "eta_minutes": eta,
        "cancel_reason": cancel_reason,
        "event_ts": now_ts(),
    })


def emit_telemetry(em: Emitter, v: Vehicle):
    em.send(TOPICS["telemetry"], v.vehicle_id, {
        "event_id": new_id("tel"),
        "vehicle_id": v.vehicle_id,
        "ride_id": v.ride["ride_id"] if v.ride else None,
        "lat": round(v.lat, 6),
        "lon": round(v.lon, 6),
        "speed_kmh": round(v.speed, 1),
        "heading_deg": v.heading,
        "battery_pct": round(v.battery, 1),
        "autonomy_mode": v.mode,
        "lidar_ok": v.sensors["lidar"],
        "camera_ok": v.sensors["camera"],
        "radar_ok": v.sensors["radar"],
        "event_ts": now_ts(),
    })


def emit_safety(em: Emitter, v: Vehicle):
    etype = fake.random_element(SAFETY_PROBS)
    severities, desc = SAFETY_TYPES[etype]
    if etype == "sensor_degraded":
        broken = fake.random_element(list(v.sensors))
        v.sensors[broken] = False
        desc = f"{desc} ({broken})"
    if etype == "remote_assistance_requested":
        v.mode = "remote_assist"
    elif etype == "disengagement":
        v.mode = "manual"
    em.send(TOPICS["safety"], v.vehicle_id, {
        "event_id": new_id("saf"),
        "vehicle_id": v.vehicle_id,
        "ride_id": v.ride["ride_id"] if v.ride else None,
        "event_type": etype,
        "severity": fake.random_element(severities),
        "description": desc,
        "lat": round(v.lat, 6),
        "lon": round(v.lon, 6),
        "resolved": fake.boolean(chance_of_getting_true=70),
        "event_ts": now_ts(),
    })


def emit_payment(em: Emitter, ride: dict):
    em.send(TOPICS["payments"], ride["ride_id"], {
        "payment_id": new_id("pay"),
        "ride_id": ride["ride_id"],
        "rider_id": ride["rider_id"],
        "amount": round(ride["fare"] * rnd(0.95, 1.2), 2),
        "tip": fake.random_element([0, 0, 1, 2, 3, 5]),
        "currency": "USD",
        "method": fake.random_element(PAY_METHODS),
        "status": fake.random_element(PAYMENT_STATUS_PROBS),
        "paid_at": now_ts(),
    })


# ----------------------------------------------------------------- simulación
def run(args):
    em = Emitter(args.bootstrap, args.dry_run, args.corrupt_rate)
    fleet = [Vehicle(i + 1) for i in range(args.vehicles)]
    tick = 0
    start = time.time()
    last_tick = start
    print(f"Simulando {args.vehicles} vehículos -> {args.bootstrap}  (Ctrl+C para parar)")

    try:
        while True:
            now = time.time()
            if args.duration and now - start >= args.duration:
                break
            dt = now - last_tick
            last_tick = now
            tick += 1

            # 1) nuevas solicitudes de viaje
            idle = [v for v in fleet if v.ride is None and v.mode == "autonomous"]
            if idle and chance(args.request_chance):
                v = fake.random_element(idle)
                rider_id = fake.bothify("RDR-#####")
                request_id = new_id("req")
                req = emit_request(em, rider_id, v.city, request_id)
                v.ride = {
                    "ride_id": new_id("ride"),
                    "request_id": request_id,
                    "rider_id": rider_id,
                    "vehicle_id": v.vehicle_id,
                    "fare": req["estimated_fare"],
                    "stage": None,
                    "stage_start": now,
                    "stage_len": rnd(3, 6),
                }
                emit_status(em, v.ride, "matched", eta=fake.random_int(2, 8))

            # 2) avance del ciclo de vida de cada viaje
            for v in fleet:
                r = v.ride
                if r and now - r["stage_start"] >= r["stage_len"]:
                    stage = r["stage"]
                    r["stage_start"] = now
                    if stage in ("matched", "vehicle_arriving") and chance(5):
                        emit_status(em, r, "cancelled",
                                    cancel_reason=fake.random_element(CANCEL_REASONS))
                        v.ride = None
                    elif stage == "matched":
                        r["stage_len"] = rnd(5, 10)
                        emit_status(em, r, "vehicle_arriving", eta=fake.random_int(1, 4))
                    elif stage == "vehicle_arriving":
                        r["stage_len"] = rnd(3, 5)
                        emit_status(em, r, "passenger_boarded")
                    elif stage == "passenger_boarded":
                        r["stage_len"] = rnd(20, 40)
                        emit_status(em, r, "in_progress")
                    elif stage == "in_progress":
                        emit_status(em, r, "completed")
                        emit_payment(em, r)
                        v.ride = None
                        v.mode = "autonomous"
                        v.sensors = {"lidar": True, "camera": True, "radar": True}

            # 3) movimiento, telemetría y eventos de seguridad
            for v in fleet:
                v.step(dt)
                if tick % args.telemetry_every == 0:
                    emit_telemetry(em, v)
                if chance(args.safety_chance):
                    emit_safety(em, v)

            if tick % 10 == 0:
                print(f"[{now_ts()}] mensajes enviados: {em.sent}  errores: {em.errors}")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nInterrumpido por el usuario.")
    finally:
        em.close()
        print(
            f"Fin. Total: {em.sent} | válidos: {em.valid} "
            f"| corruptos: {em.corrupted} | errores Kafka: {em.errors}"
        )


def main():
    ap = argparse.ArgumentParser(description="Productor Kafka de eventos Waymo simulados")
    ap.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP, help="brokers Kafka")
    ap.add_argument("--vehicles", type=int, default=10, help="tamaño de la flota")
    ap.add_argument("--interval", type=float, default=1.0, help="segundos por ciclo")
    ap.add_argument("--telemetry-every", type=int, default=3, help="telemetría cada N ciclos")
    ap.add_argument("--request-chance", type=float, default=50,
                    help="%% de probabilidad de nueva solicitud por ciclo")
    ap.add_argument("--safety-chance", type=float, default=1,
                    help="%% de probabilidad de evento de seguridad por vehículo y ciclo")
    ap.add_argument("--duration", type=int, default=0, help="segundos totales (0 = infinito)")
    ap.add_argument("--corrupt-rate", type=float, default=2.0,
                    help="porcentaje de mensajes con JSON malformado (por defecto: 2)")
    ap.add_argument("--dry-run", action="store_true", help="imprime los mensajes sin enviarlos")
    run(ap.parse_args())


if __name__ == "__main__":
    main()