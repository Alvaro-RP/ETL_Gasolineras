"""
Extracción local de la API REST de MITECO.

Alternativa cuando la API no es accesible
desde Databricks Free Edition.
"""

import json
import time
from datetime import datetime
from pathlib import Path

import requests

URL = (
    "https://sedeaplicaciones.minetur.gob.es/"
    "ServiciosRESTCarburantes/PreciosCarburantes/"
    "EstacionesTerrestres/"
)

TIMEOUT = 10
MAX_INTENTOS = 4
BACKOFF = 1

DESTINO = Path("raw") / "miteco"


def extraer_miteco():
    for intento in range(1, MAX_INTENTOS + 1):
        try:
            respuesta = requests.get(
                URL,
                timeout=TIMEOUT
            )
            respuesta.raise_for_status()

            datos = respuesta.json()

            if not datos.get("ListaEESSPrecio"):
                raise ValueError(
                    "La respuesta no contiene estaciones."
                )

            return datos

        except (requests.RequestException, ValueError) as error:
            print(f"Intento {intento}: {error}")

            if intento == MAX_INTENTOS:
                raise

            time.sleep(BACKOFF * 2 ** (intento - 1))


if __name__ == "__main__":
    datos = extraer_miteco()

    DESTINO.mkdir(parents=True, exist_ok=True)

    fecha = datetime.now().strftime("%Y%m%d")

    archivo = DESTINO / (
        f"miteco_estaciones_terrestres_{fecha}.json"
    )

    with archivo.open("w", encoding="utf-8") as f:
        json.dump(datos, f, ensure_ascii=False)

    print(f"Archivo guardado: {archivo}")
    print(f"Estaciones: {len(datos['ListaEESSPrecio'])}")