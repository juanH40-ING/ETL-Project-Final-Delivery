# Arquitectura y puertos del proyecto

Este diagrama describe la ejecución local actual: Airflow y Streamlit corren en el equipo anfitrión; Docker Compose contiene Kafka y Zookeeper. Las fuentes CSV se leen desde disco y la base de datos es un archivo SQLite, por lo que esos pasos no usan puertos TCP.

```mermaid
flowchart LR
    browser[ navegador del usuario ]
    subgraph host[Equipo anfitrión]
        airflow[Airflow standalone\nDAG ETL diario\nUI TCP 8080]
        extract[Extractores ETL]
        transform[Transformar e integrar\n+ validar calidad]
        db[(SQLite\ndatabase/cali_mobility_dw.db)]
        producer[Productor Kafka\nstreaming/producer.py]
        consumer[Consumidor y scoring\nthread de Streamlit]
        streamlit[Streamlit\ndashboard/app.py\nHTTP/WebSocket TCP 8501]
        csv[(CSV en data/raw)]
    end
    subgraph compose[Docker Compose]
        kafka[Kafka\ncontainer etl_kafka\nTCP 9092]
        zk[ZooKeeper\ncontainer etl_zookeeper\nTCP 2181]
    end
    meteo[Open-Meteo\napi.open-meteo.com\nHTTPS TCP 443]

    browser -->|HTTP/WebSocket :8501| streamlit
    browser -->|HTTP :8080| airflow
    airflow --> extract
    csv -->|lectura local; sin puerto| extract
    extract <-->|GET / respuesta\nHTTPS TCP :443| meteo
    extract --> transform --> db
    airflow -->|orquesta tareas| producer
    db -->|consulta SQL local; sin puerto| producer
    producer -->|produce eventos TCP :9092| kafka
    kafka <-->|suscripción/fetch y eventos TCP :9092| consumer
    consumer -->|predicciones SQL local; sin puerto| db
    consumer -->|estado en memoria| streamlit
    kafka -->|conexión interna Docker\nzookeeper:2181| zk
```

## Puertos y conexiones

| Puerto/protocolo | Dirección | Componente | Uso |
|---|---|---|---|
| `8501/TCP` | Entrante al equipo | Streamlit | Navegador → dashboard (`http://localhost:8501`). |
| `8080/TCP` | Entrante al equipo | Airflow standalone | Navegador → interfaz Airflow (`http://localhost:8080`). |
| `9092/TCP` | Entrante al contenedor Kafka, publicado en el equipo | Kafka | Productor y consumidor locales se conectan al broker en `localhost:9092`. |
| `2181/TCP` | Interno a Docker; también publicado por Compose | ZooKeeper | Kafka se conecta al servicio Docker `zookeeper:2181`. Para este uso local normalmente no hace falta acceder desde el navegador. |
| `443/TCP` | Saliente del equipo | Open-Meteo | El extractor realiza un `GET` HTTPS a `https://api.open-meteo.com/v1/forecast`; el puerto de origen del cliente es dinámico. |

Los puertos **8501, 8080, 9092 y 2181** son los puertos de destino donde escucha cada servicio. Las respuestas HTTP, Kafka y HTTPS regresan por la conexión que abrió el cliente; no requieren definir un puerto de salida fijo. El sistema operativo asigna puertos de origen temporales a esas conexiones.

SQLite no es un servidor: el ETL, el productor y el consumidor acceden a un archivo local y no a un puerto de base de datos. La extracción de CSV también es una lectura local. Airflow y Streamlit no están dentro del `docker-compose.yml` de este proyecto; por eso la dirección Kafka anunciada como `localhost:9092` funciona desde procesos locales. Si se movieran a contenedores, habría que cambiar la dirección anunciada de Kafka para que apunte al nombre del servicio dentro de la red Docker.

## Configuración en el código

- Mapeos Docker de `2181` y `9092`: [`docker-compose.yml`](../docker-compose.yml).
- Dirección Kafka y URL de Open-Meteo: [`src/utils/config.py`](../src/utils/config.py).
- Petición HTTPS a Open-Meteo: [`src/etl/extract.py`](../src/etl/extract.py).
- Interfaz Streamlit: [`dashboard/app.py`](../dashboard/app.py); puerto por defecto `8501` de Streamlit.
- Productor Kafka: [`streaming/producer.py`](../streaming/producer.py).
- Consumidor Kafka: [`streaming/consumer.py`](../streaming/consumer.py).
- DAG y ejecución diaria: [`dags/cali_mobility_etl_dag.py`](../dags/cali_mobility_etl_dag.py).
