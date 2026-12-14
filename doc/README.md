Big Data - Tarea 1

Este proyecto utiliza Apache Spark y PySpark para procesar datos de actividades de ciclismo y determinar los cinco mejores ciclistas de cada provincia según la cantidad total de kilómetros recorridos y el promedio diario de kilómetros recorridos.

Datos de entrada

El proyecto incluye tres archivos CSV ubicados en el directorio data.

Archivo	Columnas
ciclista.csv	cedula, nombre, provincia
ruta.csv	codigo_ruta, nombre_ruta, kilometros
actividad.csv	codigo_ruta, cedula, fecha

Los archivos CSV no contienen encabezados.

El conjunto de datos de prueba contiene:

* 70 ciclistas.
* 12 rutas.
* 1200 actividades de ciclismo.

Construcción y ejecución del contenedor

Desde el directorio raíz del proyecto, ejecutar:

docker build --tag tarea1-final .
docker run --rm -i -t tarea1-final /bin/bash

<p align="center">
  <img src="images/docker-build.png" alt="Construcción de la imagen Docker" width="800">
</p>

Activación del entorno de Python

Una vez dentro del contenedor, ejecutar:

source /opt/venv/bin/activate
cd /src

Ejecución de las pruebas unitarias

Para verificar el funcionamiento correcto del programa, ejecutar:

pytest

El resultado esperado es:

<p align="center">

  <img src="images/pytest-results.png" alt="Resultados de las pruebas unitarias" width="800">

</p>

Las pruebas unitarias permiten verificar la carga de datos, la unión de DataFrames, las agregaciones intermedias, la generación de rankings y el comportamiento del programa ante casos especiales.

Ejecución del programa principal

Para ejecutar el programa, utilizar el siguiente comando:

spark-submit main.py data/ciclista.csv data/ruta.csv data/actividad.csv

El programa recibe como argumentos las rutas de los tres archivos CSV y genera las siguientes tablas:

* Total de kilómetros recorridos por provincia.
* Cinco ciclistas con mayor cantidad de kilómetros recorridos por provincia.
* Cinco ciclistas con mayor promedio diario de kilómetros recorridos por provincia.


### Total de kilómetros recorridos por provincia

<p align="center">
  <img src="images/province-totals.png" alt="Total de kilómetros por provincia" width="800">
</p>

### Cinco mejores ciclistas por kilómetros recorridos

<p align="center">
  <img src="images/top-total-km.png" alt="Ranking por kilómetros totales" width="800">
</p>

### Cinco mejores ciclistas por promedio diario

<p align="center">
  <img src="images/top-daily-average.png" alt="Ranking por promedio diario" width="800">
</p>

Consideraciones de implementación

* A los ciclistas que no registran actividades se les asigna un total de cero kilómetros recorridos.
* El promedio diario se calcula considerando únicamente los días en los que el ciclista registra actividades.
* Los ciclistas sin actividades registradas no se incluyen en el ranking de promedio diario.
* Las actividades repetidas se consideran registros válidos, ya que un ciclista puede recorrer una misma ruta varias veces durante un mismo día.
* Para generar los rankings por provincia se utilizan funciones de ventana (Window Functions) de PySpark.
* En caso de empate, se utiliza el número de cédula del ciclista en orden ascendente como criterio de desempate.
* Si una provincia cuenta con menos de cinco ciclistas elegibles para un ranking, se muestran únicamente los ciclistas disponibles.

Estructura del proyecto

tarea1/
├── Dockerfile
├── .dockerignore
├── .gitignore
├── conftest.py
├── main.py
├── pytest.ini
├── tests.py
├── data/
│   ├── actividad.csv
│   ├── ciclista.csv
│   └── ruta.csv
├── functions/
│   ├── __init__.py
│   └── functions.py
└── doc/
    ├── README.md
    └── images/

Recursos de apoyo

Para el desarrollo de este proyecto se utilizó el Dockerfile proporcionado por el profesor como parte de los materiales del curso. Asimismo, se siguió la estructura de directorios, la organización del código y las recomendaciones de implementación y pruebas unitarias sugeridas en el documento FAQ facilitado por el profesor. Los datos utilizados fueron generados por IA.