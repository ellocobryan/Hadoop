import json
import os
import time
import requests
from kafka import KafkaProducer

URL_API = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_abastecimiento_ellocobryan")
CONSULTAS = int(os.getenv("NUM_CONSULTAS", "2"))
INTERVALO_SEG = int(os.getenv("INTERVALO_SEG", "15"))

def crear_productor():
    return KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3
    )

def consultar_y_publicar(productor, numero_consulta):
    respuesta = requests.get(URL_API, timeout=20)
    respuesta.raise_for_status()
    datos = respuesta.json()
    estaciones = datos.get("data", {}).get("stations", [])
    last_updated = datos.get("last_updated")

    print(f"\n=== Consulta #{numero_consulta} | Total estaciones recibidas: {len(estaciones)} | last_updated={last_updated} ===")
    enviados = 0
    for est in estaciones:
        station_id = str(est.get("station_id", "")).strip()
        if not station_id:
            continue

        mensaje = {
            "station_id": station_id,
            "num_bikes_available": int(est.get("num_bikes_available", 0)),
            "num_docks_available": int(est.get("num_docks_available", 0)),
            "last_reported": int(est.get("last_reported", 0))
        }

        futuro = productor.send(TOPICO, key=station_id, value=mensaje)
        meta = futuro.get(timeout=20)
        enviados += 1

        # Imprimir las primeras 5 y la última confirmación por consulta para lectura limpia
        if enviados <= 5 or enviados == len(estaciones):
            print(f"Publicado: station_id={station_id} | bikes={mensaje['num_bikes_available']} | particion={meta.partition} | offset={meta.offset}")

    productor.flush()
    print(f"Consulta #{numero_consulta} finalizada. Mensajes publicados: {enviados}")

def main():
    productor = crear_productor()
    try:
        for i in range(1, CONSULTAS + 1):
            consultar_y_publicar(productor, i)
            if i < CONSULTAS:
                print(f"Esperando {INTERVALO_SEG} segundos para la siguiente consulta periódica...")
                time.sleep(INTERVALO_SEG)
    finally:
        productor.close()

if __name__ == "__main__":
    main()
