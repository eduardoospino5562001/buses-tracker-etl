"""Simulador de buses: genera posiciones GPS y las envia a Kafka."""
import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ── Configuracion ──────────────────────────────────────────
KAFKA_BROKER = "kafka:9092"
TOPIC = "posiciones_bus"
NUM_BUSES = 5
INTERVALO = 3  # segundos entre cada envio

# Zonas de Villavicencio (centro y barrios)
RUTAS = [
    {"nombre": "Centro → Vanguardia",    "inicio": (4.1420, -73.6260), "fin": (4.1250, -73.6100)},
    {"nombre": "Centro → Siete de Agosto","inicio": (4.1420, -73.6260), "fin": (4.1550, -73.6400)},
    {"nombre": "Centro → Porfia",         "inicio": (4.1420, -73.6260), "fin": (4.1300, -73.6500)},
    {"nombre": "Centro → La Esperanza",   "inicio": (4.1420, -73.6260), "fin": (4.1600, -73.6200)},
    {"nombre": "Terminal → Catumare",     "inicio": (4.1350, -73.6350), "fin": (4.1480, -73.6150)},
]


def crear_producer():
    """Conecta con Kafka, reintenta si el broker no esta listo."""
    for intento in range(10):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
        except NoBrokersAvailable:
            print(f"Esperando Kafka... intento {intento + 1}/10")
            time.sleep(5)
    raise RuntimeError("No se pudo conectar a Kafka")


def mover_bus(lat_ini, lon_ini, lat_fin, lon_fin, progreso):
    """Interpola posicion entre punto de inicio y fin segun el progreso (0.0 a 1.0)."""
    lat = lat_ini + (lat_fin - lat_ini) * progreso
    lon = lon_ini + (lon_fin - lon_ini) * progreso
    # Agrega ruido GPS realista (+/- 0.0005 grados ≈ 50 metros)
    lat += random.uniform(-0.0005, 0.0005)
    lon += random.uniform(-0.0005, 0.0005)
    return round(lat, 6), round(lon, 6)


def main():
    print("[PRODUCER] Conectando a Kafka...")
    producer = crear_producer()
    print(f"[PRODUCER] Conectado. {NUM_BUSES} buses en {len(RUTAS)} rutas.")

    # Cada bus avanza a su propio ritmo
    progreso = [0.0] * NUM_BUSES

    while True:
        for i in range(NUM_BUSES):
            ruta = RUTAS[i]

            # Avanzar progreso (cuando llega al final, reinicia en sentido contrario)
            progreso[i] += random.uniform(0.05, 0.15)
            if progreso[i] > 1.0:
                progreso[i] = 0.0  # vuelve a empezar

            lat, lon = mover_bus(
                ruta["inicio"][0], ruta["inicio"][1],
                ruta["fin"][0],    ruta["fin"][1],
                progreso[i],
            )

            mensaje = {
                "bus_id": f"BUS-{i+1:03d}",
                "ruta": ruta["nombre"],
                "latitud": lat,
                "longitud": lon,
                "velocidad": round(random.uniform(10, 50), 1),
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }

            producer.send(TOPIC, value=mensaje)
            print(f"  Enviado: {mensaje['bus_id']} | {ruta['nombre']} | {lat}, {lon}")

        print(f"[PRODUCER] {NUM_BUSES} mensajes enviados. Esperando {INTERVALO}s...\n")
        time.sleep(INTERVALO)


if __name__ == "__main__":
    main()
