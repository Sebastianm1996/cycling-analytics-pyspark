# Cycling Analytics with PySpark

Proyecto de procesamiento y análisis de datos de ciclismo mediante Python y Apache Spark, utilizando Docker como entorno de ejecución y pytest para la implementación de pruebas unitarias.

## Construcción y ejecución del contenedor

Para construir la imagen y ejecutar el contenedor:

```bash
docker build --tag tarea1-final .
docker run --rm -i -t tarea1-final /bin/bash
```

<p align="center">
  <img src="doc/images/docker-build.png" width="800">
</p>

## Ejecución del programa

Dentro del contenedor, ejecutar:

```bash
source /opt/venv/bin/activate
cd /src
spark-submit main.py data/ciclista.csv data/ruta.csv data/actividad.csv
```

El programa recibe tres archivos CSV:

- `ciclista.csv`: información de los ciclistas.
- `ruta.csv`: información de las rutas y sus distancias.
- `actividad.csv`: registro de las actividades realizadas.

## Pruebas unitarias

Para ejecutar las pruebas unitarias:

```bash
pytest -v
```

Las pruebas permiten verificar el correcto funcionamiento de las funciones implementadas para el procesamiento y análisis de los datos.

<p align="center">
  <img src="doc/images/pytest-results.png" width="800">
</p>

## Resultados

### Kilómetros totales por provincia

<p align="center">
  <img src="doc/images/province-totals.png" width="800">
</p>

### Ciclistas con mayor cantidad de kilómetros recorridos

<p align="center">
  <img src="doc/images/top-total-km.png" width="800">
</p>

### Ciclistas con mayor promedio diario de kilómetros recorridos

<p align="center">
  <img src="doc/images/top-daily-average.png" width="800">
</p>

## Estructura del repositorio

```text
.
├── data/
│   ├── ciclista.csv
│   ├── ruta.csv
│   └── actividad.csv
├── doc/
│   └── images/
│       ├── docker-build.png
│       ├── pytest-results.png
│       ├── province-totals.png
│       ├── top-total-km.png
│       └── top-daily-average.png
├── functions/
│   ├── __init__.py
│   └── functions.py
├── .dockerignore
├── .gitignore
├── Dockerfile
├── conftest.py
├── main.py
├── pytest.ini
├── tests.py
└── README.md
```

## Tecnologías utilizadas

- Python 3.11
- Apache Spark
- PySpark 3.5.3
- Java 17
- Docker
- pytest

## Referencias y recursos utilizados

Para el desarrollo del proyecto se utilizaron como referencia los ejemplos y materiales proporcionados por el profesor del curso de Big Data del Tecnológico de Costa Rica.

Se siguió la estructura y las recomendaciones establecidas en el documento FAQ proporcionado por el profesor.

Los datos utilizados fueron generados de manera sintética con asistencia de inteligencia artificial.