import requests

# Función para lanzar peticiones GET a la url
def get_values(url):
    response = requests.get(url) # Lanza una petición GET a la URL
    response.raise_for_status()  # Lanza error si la petición falla
    return response.json()   