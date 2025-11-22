import io
import os
import azure.functions as func
import datetime
import json
import requests
import logging
import pandas as pd
from dotenv import load_dotenv
from azure.storage.blob import BlobServiceClient

load_dotenv()

app = func.FunctionApp()


DOMAIN = os.getenv("DOMAIN")
AZURE_BLOB_STORAGE_CONNECTION_STRING=os.getenv("BLOB_STORAGE_CONNECTION_STRING")
BLOB_CONTAINER_NAME=os.getenv("BLOB_CONTAINER_NAME")
STORAGE_ACCOUNT_NAME = os.getenv("STORAGE_ACCOUNT_NAME")

@app.queue_trigger(arg_name="azqueue", 
                queue_name="requests",
                connection="QueueAzureWebJobsStorage") 
def QueueTriggerPokeReport(azqueue: func.QueueMessage):
    body = azqueue.get_body().decode('utf-8')
    record = json.loads(body)
    id = record[0]["id"]

    update_request(id, "inprogress")
    logging.info(f"message: {id}")
    request = get_request(id)
    pokemons = get_pokemons(request["type"])
    logging.info(f'Ejemplar de tipo {request["type"]}: {pokemons[0]}')

    csv_bytes = generate_csv(pokemons)
    logging.info(f"CSV generado")

    blob_name = f'{request["type"]}_type_pokemon_report_{id}.csv'
    logging.info(f"Blob {blob_name} generado")

    upload_csv_blob_storage(blob_name=blob_name, data=csv_bytes)
    logging.info(f"Blob {blob_name} almacenado")
    url_completa = f'https://{STORAGE_ACCOUNT_NAME}.blob.core.windows.net/reportes/{blob_name}'
    update_request(id, "completed", url_completa)

def update_request(id: int, status: str, url: str = None) -> dict:
    payload = {
        "status" : status,
        "id": id
    }

    if url:
        payload["url"] = url
    
    response = requests.put(f"{DOMAIN}/api/request", json=payload)
    return response.json()

def get_pokemons(type: str)-> dict:
    pokeapi_url = f"https://pokeapi.co/api/v2/type/{type}/"
    response = requests.get(pokeapi_url)
    data = response.json()
    pokemon_entries = data.get("pokemon", [])
    pokemons = [ p["pokemon"] for p in pokemon_entries ]
    return pokemons

def get_request(id: int) -> dict:
    response = requests.get(f"{DOMAIN}/api/request/{id}")
    return response.json()[0]

def generate_csv(pokemon_list: list) -> bytes:
    df = pd.DataFrame(pokemon_list)
    output = io.StringIO()
    pokemon_csv = df.to_csv(output, index=False, encoding='utf-8')
    csv_bytes = output.getvalue().encode('utf-8')
    output.close()
    return csv_bytes

def upload_csv_blob_storage(blob_name: str, data: bytes):
    try:
        blob_service_client = BlobServiceClient.from_connection_string(AZURE_BLOB_STORAGE_CONNECTION_STRING)
        blob_client = blob_service_client.get_blob_client(container = BLOB_CONTAINER_NAME, blob=blob_name)
        blob_client.upload_blob(data, overwrite=True)
    except Exception as e:
        logging.error(f"Error al subir el archivo {e}")
        raise