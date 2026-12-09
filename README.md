# Trabajo de Apache Kafka
## Por: [SoyaR08](https://github.com/SoyaR08) y [Marioph03](https://github.com/Marioph03)
**Advertencia, este proyecto ha sido desarrollado completamente usando un entorno virtual de python, se recomienda encarecidamente que se active para evitar problemas**

```powershell
# Activar entorno virtual en Windows

venv\Scripts\activate
```

## Estructura de carpetas
```python
    Kafka python
    ├── README.md
    ├── api_client.py # Archivo donde se realizan las peticiones http
    ├── config.py # Archivo donde se guardan las variables de entorno
    ├── kafka.py # Archivo principal del proyecto, donde se interconectan todos los módulos
    ├── kafka_client.py # Aquí es donde ocurre toda la interacción con Apache Kafka
    ├── process_data.py # Aquí se realizan las transformaciones de datos necesarias
    ├── received_csv_messages # Aquí se guardarán los datos consumidos por el consumer en un archivo csv
    ├── received_img_messages # Aquí se guardarán las imágenes consumidas por el consumer
    └── send_img # Aquí se guardan las imágenes que se subirán al topic de imágenes 
```
