# Archivo de configuración

# Kafka
BROKERS = "localhost:19092,localhost:19093,localhost:19094,localhost:19095"

# Http Requests
API_URL = "https://api.waqi.info/feed/"
API_TOKEN = "2cd78dd8f9b36a66d201c9b160a99c4eaf490eb5"
API_STATIONS = [8492, 8496, 8493, 8491, 8495]

# CSV
CSV_HEADER = "aqi,station_id,station_name,timestamp_iso,temperature_c"
RECEIVED_CSV_PATH = "received_csv_messages/"

# Img path
IMGS = ["cascade.png", "maven.png", "relacional.png", "sqlmath.png"]
IMG_PATH = "send_img/"
RECEIVED_IMG_PATH = "received_img_messages/"