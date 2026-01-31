# Activar entorno virtual venv\Scripts\activate
from kafka_client import getAdminClient, show_cluster_info, create_topics, create_producer, create_consumer, send_csv_messages, read_csv_messages, send_img_messages, read_img_messages
from process_data import create_dataframe, deserialize_csv_message, save_csv_messages, save_imgs


def main():

    admin = getAdminClient()

    show_cluster_info(admin)

    create_topics(admin)

    producer = create_producer()

    df = create_dataframe()

    result = send_csv_messages(producer, "demo-topic-csv", df.to_csv(index=False).splitlines())
    round = 1

    if result == 0:
        print("Todos los mensajes fueron enviados correctamente.")

    result_img = send_img_messages(producer)

    if result_img == 0:
        print("Todos los mensajes fueron enviados correctamente.")

    consumer_csv, consumer_img = create_consumer("demo-topic-csv", "grupo-csv"), create_consumer("demo-topic-img", "grupo-img")

    obteined_messages = read_csv_messages(consumer_csv)
    
    print("Mensajes obtenidos del topic 'demo-topic-csv':")
    
    deserialized_messages = deserialize_csv_message(obteined_messages)

    save_csv_messages(deserialized_messages, round)
    round += 1

    img_binary = read_img_messages(consumer_img)

    save_imgs(img_binary)


if __name__ == "__main__":
    main()