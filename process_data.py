from api_client import get_values
from config import API_URL, API_TOKEN, API_STATIONS, RECEIVED_CSV_PATH, RECEIVED_IMG_PATH
import pandas as pd
import os


def create_dataframe():

    data_list = []

    for stat in API_STATIONS:
        data = get_values(f"{API_URL}@{stat}/?token={API_TOKEN}")

        parsed = {
            "aqi": data["data"]["aqi"],
            "station_id": data["data"]["idx"],
            "station_name": data["data"]["city"]["name"],
            "timestamp_iso": data["data"]["time"]["iso"],
            "temperature_c": data["data"]["iaqi"]["t"]["v"]
        }

        # print(parsed)

        data_list.append(parsed)


    df = pd.DataFrame(data_list)
    # print(df)

    return df

def deserialize_csv_message(message_list):
    ds_message_list = []
    for t in message_list:
        ds_message_list.append(t.split("aqi,station_id,station_name,timestamp_iso,temperature_c")[1].strip().splitlines()[0])
        print(t.split("aqi,station_id,station_name,timestamp_iso,temperature_c")[1].strip().splitlines()[0])

    return ds_message_list

def save_csv_messages(messages, round):

    path = f"{RECEIVED_CSV_PATH}received_messages_round_{round}.csv"
    with open(path, "w") as f:
        f.write("aqi,station_id,station_name,timestamp_iso,temperature_c\n")
        for msg in messages:
            f.write(f"{msg}\n")

def save_imgs(data):
    i = 1
    for d in data:

        filename = f"{RECEIVED_IMG_PATH}img_{i}.jpg"

        with open(filename, "wb") as f:
            f.write(d)

        i += 1