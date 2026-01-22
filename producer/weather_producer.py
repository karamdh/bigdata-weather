import os
import requests
import json
import time
from kafka import KafkaProducer

API_URL = "https://api.open-meteo.com/v1/forecast"

LAT = float(os.getenv("LAT", "52.52"))
LON = float(os.getenv("LON", "13.41"))

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "weather_transformed")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")


def fetch_weather():
    params = {
        "latitude": LAT,
        "longitude": LON,
        "current_weather": "true",
    }
    resp = requests.get(API_URL, params=params, timeout=10)
    resp.raise_for_status()
    return resp.json().get("current_weather", {})


def transform_weather(record: dict) -> dict:
    # Convertir Celsius en Fahrenheit
    if "temperature" in record and record["temperature"] is not None:
        record["temp_f"] = record["temperature"] * 9 / 5 + 32

    # Alerte vent fort
    record["high_wind_alert"] = record.get("windspeed", 0) > 10
    return record


def main():
    print("Weather streaming producer starting...", flush=True)
    print(f"Kafka broker: {KAFKA_BROKER}, topic: {KAFKA_TOPIC}", flush=True)

    producer = None

    # Attendre Kafka (retry)
    while producer is None:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                api_version_auto_timeout_ms=10000,
                request_timeout_ms=15000,
            )
            print("Connected to Kafka.", flush=True)
        except Exception as e:
            print(f"Kafka not ready yet, retrying in 5s... Error: {e}", flush=True)
            time.sleep(5)

    print("Weather streaming producer started...", flush=True)

    while True:
        try:
            weather = fetch_weather()
            if weather:
                transformed = transform_weather(weather)
                producer.send(KAFKA_TOPIC, transformed)
                producer.flush()
                print("Sent to weather_transformed:", transformed, flush=True)
        except Exception as e:
            print("Error fetching or sending weather:", e, flush=True)

        time.sleep(30)


if __name__ == "__main__":
    main()
