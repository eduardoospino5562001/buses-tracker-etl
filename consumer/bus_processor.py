"""Consumidor Kafka: recibe posiciones de buses y las guarda en MySQL."""
import json
import time
import pymysql
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# ── Configuracion ──────────────────────────────────────────
KAFKA_BROKER = "kafka:9092"
TOPIC = "posiciones_bus"
DB_HOST = "mysql"
DB_USER = "root"
DB_PASSWORD = "root123"
DB_NAME = "buses"


def conectar_mysql():
    """Conecta a MySQL, reintenta si no esta listo."""
    for intento in range(10):
        try:
            conn = pymysql.connect(
                host=DB_HOST,
                user=DB_USER,
                password=DB_PASSWORD,
                database=DB_NAME,
            )
            return conn
        except pymysql.MySQLError:
            print(f"Esperando MySQL... intento {intento + 1}/10")
            time.sleep(5)
    raise RuntimeError("No se pudo conectar a MySQL")


def crear_consumer():
    """Conecta a Kafka como consumidor del topico de posiciones."""
    for intento in range(10):
        try:
            return KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="latest",
            )
        except NoBrokersAvailable:
            print(f"Esperando Kafka... intento {intento + 1}/10")
            time.sleep(5)
    raise RuntimeError("No se pudo conectar a Kafka")


def guardar_posicion(cursor, datos):
    """Inserta una posicion en la tabla MySQL."""
    cursor.execute(
        """
        INSERT INTO posiciones_bus (bus_id, ruta, latitud, longitud, velocidad, timestamp)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (datos["bus_id"], datos["ruta"], datos["latitud"], datos["longitud"],
         datos["velocidad"], datos["timestamp"]),
    )


def main():
    print("[CONSUMER] Conectando a MySQL...")
    conn = conectar_mysql()
    cursor = conn.cursor()
    print("[CONSUMER] MySQL listo.")

    print("[CONSUMER] Conectando a Kafka...")
    consumer = crear_consumer()
    print(f"[CONSUMER] Escuchando topico '{TOPIC}'...\n")

    for mensaje in consumer:
        datos = mensaje.value
        guardar_posicion(cursor, datos)
        conn.commit()
        print(f"  Guardado: {datos['bus_id']} | {datos['latitud']}, {datos['longitud']} | {datos['velocidad']} km/h")


if __name__ == "__main__":
    main()
