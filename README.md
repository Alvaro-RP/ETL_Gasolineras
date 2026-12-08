# ETL Gasolineras — España

## Trabajo 1 · Pipeline de ingesta y calidad del dato

**Universidad:** CUNEF Universidad  
**Máster:** Máster Universitario en Ciencia de Datos e Inteligencia Artificial  
**Asignatura:** Extracción, Transformación y Carga (ETL)  
**Curso académico:** 2026–2027  
**Integrantes:** Álvaro Rodriguez Prada e Isaac Parro Capdevila  
**Fecha de entrega:** 08/12/2026

---

## 1. Dominio y preguntas de negocio

El proyecto consiste en el desarrollo de un pipeline ETL sobre las estaciones de servicio de España, utilizando información relativa a los precios de los carburantes, la localización geográfica y las características de las gasolineras.

Se utilizan tres fuentes de datos abiertas: MITECO, OpenStreetMap y Overture Maps.

El proyecto se desarrolla en Databricks Free Edition mediante Python, PySpark, SQL y Delta Lake, siguiendo una arquitectura lakehouse con las capas Bronze y Silver.

El objetivo del Trabajo 1 es realizar la extracción, ingesta, perfilado, limpieza y evaluación de la calidad de los datos, preparando una base para el modelo dimensional que se desarrollará en el Trabajo 2.

### Preguntas de negocio

1. ¿Cómo varían los precios por provincia y comunidad autónoma?
2. ¿Cómo evolucionan los precios entre los dos periodos disponibles (03/11 y 03/12/2026)?
3. ¿Cómo se distribuyen geográficamente las estaciones de servicio?
4. ¿Qué diferencias de cobertura y calidad hay entre proveedores?
5. ¿Qué marcas tienen precios más competitivos?

Estas preguntas se abordarán en el Trabajo 2.

---

## 2. Fuentes de datos y licencias

### 2.1. Inventario de fuentes

El proyecto utiliza tres fuentes de datos, cinco conjuntos de datos y tres formatos diferentes: JSON, CSV y GeoParquet.

| Fuente | Conjunto de datos | Formato | Registros Bronze | Frecuencia | Clave de origen |
|---|---|---|---:|---|---|
| MITECO | Estaciones y precios actuales | REST/JSON | 11.574 | Diaria | IDEESS |
| MITECO | Precios históricos | REST/JSON | 11.463 | Por fecha | IDEESS |
| OpenStreetMap | Puntos de interés (POI) | CSV | 11.371 | Continua | id |
| OpenStreetMap | Metadatos | REST/CSV | 11.100 | Continua | id |
| Overture Maps | Estaciones de servicio | GeoParquet | 20.310 | Por release | id |
| **Total** | | | **65.818** | | |

El total corresponde al número de registros de las tablas Bronze, no al número de estaciones de servicio únicas.

### 2.2. MITECO

Ministerio para la Transición Ecológica y el Reto Demográfico. Fuente oficial de información sobre estaciones de servicio y precios de carburantes en España.

Se utilizan dos conjuntos de datos:

- Estaciones y precios correspondientes al 03/12/2026.
- Precios históricos correspondientes al 03/11/2026.

El conjunto histórico conserva los identificadores de las estaciones, los rótulos, la fecha de publicación y los precios del gasóleo A y la gasolina 95 E5.

**Acceso:** API REST pública sin necesidad de credenciales.

**Portal:** [Geoportal de Gasolineras](https://geoportalgasolineras.es/)

**Endpoints utilizados para obtener los archivos RAW:**

- [Estaciones terrestres](https://energia.serviciosmin.gob.es/ServiciosRestCarburantes/PreciosCarburantes/EstacionesTerrestres/)
- [Precios históricos del 03/11/2026](https://energia.serviciosmin.gob.es/ServiciosRestCarburantes/PreciosCarburantes/EstacionesTerrestresHist/03-11-2026)

El notebook de extracción conserva el endpoint configurado durante el desarrollo, correspondiente al dominio `sedeaplicaciones.minetur.gob.es`. Durante las ejecuciones realizadas, este endpoint devolvió HTTP 503, por lo que se utilizó el mecanismo de respaldo descrito en el apartado 3.6.

**Licencia y reutilización:** información del sector público en el marco de la Ley 37/2007 sobre reutilización de la información del sector público. La reutilización queda sujeta a las condiciones establecidas por el organismo de origen.

Se debe citar la fuente, conservar la información relativa a las fechas de actualización y evitar la desnaturalización de los datos o la atribución de respaldo institucional al proyecto.

- [Catálogo de datos abiertos de España](https://datos.gob.es/)
- [Ley 37/2007](https://www.boe.es/buscar/act.php?id=BOE-A-2007-19814)

### 2.3. OpenStreetMap (OSM)

Fuente colaborativa de información geográfica.

Se utilizan dos conjuntos de datos:

- Puntos de interés de estaciones de servicio, con información sobre localización, nombres, marcas y otros atributos.
- Metadatos asociados a los puntos de interés, con información sobre su versión, visibilidad y fecha de actualización.

Los puntos de interés se obtuvieron del conjunto de datos publicado por Humanitarian OpenStreetMap Team (HOT) en formato GeoParquet, filtrando los elementos con la etiqueta `amenity=fuel` y convirtiendo el resultado a CSV.

Los metadatos se obtuvieron mediante la API de OpenStreetMap 0.6, realizando consultas por lotes de identificadores.

Ambos conjuntos se almacenan en formato CSV y se relacionan mediante el campo `id`.

**Fuentes:**

- [OpenStreetMap](https://www.openstreetmap.org/)
- [Conjunto de datos HOT — España](https://production-raw-data-api.s3.amazonaws.com/ISO3/ESP/_layers/osm/points_of_interest.parquet)
- [Documentación de la API de OpenStreetMap](https://wiki.openstreetmap.org/wiki/API_v0.6)

**Licencia:** Open Data Commons Open Database License (ODbL 1.0).

**Atribución:** © OpenStreetMap contributors.

[Condiciones de licencia y reutilización](https://www.openstreetmap.org/copyright)

### 2.4. Overture Maps

Fuente de información geográfica abierta que integra datos de diferentes proveedores.

Se utiliza el tema Places, correspondiente a la release `2026-11-18.0`, seleccionando los registros de estaciones de servicio en España mediante criterios geográficos, categorías relacionadas con `gas_station` o `fuel` y código de país `ES`.

**Ruta de origen:**

`s3://overturemaps-us-west-2/release/2026-11-18.0/theme=places/type=place/`

El conjunto de datos contiene 20.310 registros en formato GeoParquet, con atributos descriptivos, geográficos y metadatos de procedencia.

**Fuentes:**

- [Overture Maps Foundation](https://overturemaps.org/)
- [Documentación oficial](https://docs.overturemaps.org/)

Las licencias identificadas en el campo `sources` del conjunto de datos son:

| Proveedor | Licencia |
|---|---|
| Overture | CDLA-Permissive-2.0 |
| Meta | CDLA-Permissive-2.0 |
| Microsoft | CDLA-Permissive-2.0 |
| Uberall | CDLA-Permissive-2.0 |
| PinMeTo | CDLA-Permissive-2.0 |
| BrightQuery | CDLA-Permissive-2.0 |
| DAC | CDLA-Permissive-2.0 |
| AllThePlaces | CC0-1.0 |
| Foursquare | Apache-2.0 |

Textos de las licencias:

- [CDLA-Permissive-2.0](https://cdla.dev/permissive-2-0/)
- [CC0-1.0](https://creativecommons.org/publicdomain/zero/1.0/)
- [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0)

### 2.5. Relación entre las fuentes

Los conjuntos de datos actuales e históricos de MITECO se relacionan mediante el identificador `IDEESS`.

Los puntos de interés y los metadatos de OpenStreetMap se relacionan mediante el identificador `id`.

Los identificadores de MITECO, OpenStreetMap y Overture Maps pertenecen a sistemas diferentes y no constituyen una clave común directa.

En Silver se preparan atributos normalizados para facilitar el cruce entre proveedores:

- `rotulo_norm`: nombre o rótulo normalizado.
- `codigo_postal`: código postal de cinco cifras, cuando está disponible.
- `latitud` y `longitud`: coordenadas geográficas en formato double.

La identificación de estaciones equivalentes entre proveedores se abordará en el Trabajo 2.

---

## 3. Cómo ejecutar el proyecto

### 3.1. Requisitos

- Databricks Free Edition.
- Unity Catalog.
- Permisos para crear esquemas, volúmenes y tablas.
- Entorno de ejecución compatible con Python, PySpark, SQL y Delta Lake.
- Acceso al repositorio de GitHub.
- Acceso a los cinco archivos RAW.

No se requieren credenciales para consultar la API pública de MITECO.

### 3.2. Obtener el repositorio

**Repositorio:** https://github.com/Alvaro-RP/ETL_Gasolineras

Para incorporar el proyecto a Databricks:

1. Acceder al Workspace.
2. Seleccionar la opción de creación de una Git Folder.
3. Introducir la URL del repositorio.
4. Seleccionar la versión correspondiente a la entrega.

También se puede clonar el repositorio mediante Git:

```bash
git clone https://github.com/Alvaro-RP/ETL_Gasolineras.git
```

### 3.3. Descargar los archivos RAW

Los archivos utilizados durante el desarrollo se encuentran disponibles en el siguiente enlace:

**[Descargar ETL_Gasolineras_RAW.zip — OneDrive](https://cunefedu-my.sharepoint.com/:u:/g/personal/a_rodriguezprada_cunef_edu/IQB32T2BSRJLR7DHTwthGDdTATStJKLUOdMpyPAjI2JUU7w?e=S9fgqX)**

El archivo ZIP contiene los cinco conjuntos de datos utilizados en el proyecto.

Los datos se obtuvieron el 03/12/2026 con apoyo de herramientas de inteligencia artificial para acceder a las fuentes y preparar los archivos de entrada.

Durante su obtención se realizaron operaciones de selección de columnas, filtrado de registros, conversión de formatos y derivación de coordenadas, según las características de cada fuente.

Una vez generados los archivos RAW, se conservaron como datos de entrada del pipeline.

Se comprobó mediante SHA-256 que los cinco archivos del ZIP coincidían con los almacenados en el volumen RAW de Databricks.

La procedencia de los archivos y sus huellas SHA-256 se detallan en el Anexo B de la memoria.

Los datos se mantienen fuera del repositorio Git.

### 3.4. Configurar el entorno y cargar los datos

1. Ejecutar el notebook `00_config` para crear el esquema y los volúmenes necesarios.
2. Descargar y descomprimir `ETL_Gasolineras_RAW.zip`.
3. Acceder a Catalog en Databricks.
4. Seleccionar el catálogo `workspace`, el esquema `etl_gasolineras` y el volumen `raw`.
5. Crear los subdirectorios necesarios y subir los cinco archivos respetando los nombres y rutas indicados a continuación.

```text
/Volumes/workspace/etl_gasolineras/raw/
├── miteco/
│   ├── miteco_estaciones_terrestres_20261203.json
│   └── miteco_hist_20261103_precios_principales.json
├── osm/
│   ├── osm_gasolineras_hot_poi.csv
│   └── osm_gasolineras_metadata_api.csv
└── overture/
    └── overture_gasolineras_es.parquet
```

Es importante mantener los nombres de los archivos y las rutas, ya que son utilizados por el notebook de extracción.

### 3.5. Orden de ejecución

| Orden | Notebook | Función |
|---:|---|---|
| 1 | `00_config` | Configuración del entorno, esquema, volúmenes y rutas. |
| 2 | `01_extraccion_bronze` | Extracción, ingesta y creación de tablas Bronze. |
| 3 | `02_perfilado` | Perfilado inicial y diagnóstico de calidad. |
| 4 | `03_transformacion_silver` | Limpieza, normalización, deduplicación y cuarentena. |
| 5 | `04_metricas_calidad` | Cálculo y comparación de métricas de calidad. |

El notebook `00_config` debe ejecutarse antes de subir los archivos RAW. Una vez realizada la carga de los archivos, se continúa con los notebooks del 01 al 04.

Cada notebook debe ejecutarse de principio a fin mediante Run all antes de continuar con el siguiente.

Los notebooks del 01 al 04 incorporan `%run ./00_config` para reutilizar la configuración común.

El flujo del proyecto es:

```text
MITECO / OpenStreetMap / Overture Maps
                  |
                  v
              Volumen RAW
                  |
                  v
             Capa Bronze
                  |
                  v
               Perfilado
                  |
                  v
         Reglas de transformación
                  |
           +------+------+
           |             |
           v             v
      Capa Silver    Cuarentena
           |
           v
     Métricas de calidad
     (Bronze vs. Silver)
```

### 3.6. Extracción alternativa de MITECO

El notebook `01_extraccion_bronze` incorpora una petición a la API REST de MITECO con:

- Timeout de 10 segundos.
- Control de códigos HTTP.
- Gestión de excepciones.
- Cuatro intentos con backoff exponencial.
- Mecanismo de respaldo mediante un archivo JSON almacenado en el volumen RAW.

Durante el desarrollo, la petición realizada desde Databricks devolvió HTTP 503 en los cuatro intentos. Tras agotar los reintentos, el notebook utilizó el archivo JSON de respaldo del 03/12/2026 y continuó con la ingesta.

La columna `_origen` permite identificar el uso del mecanismo de respaldo.

Se mantiene el endpoint configurado durante el desarrollo para conservar el comportamiento del código entregado.

La reproducción de los resultados presentados requiere utilizar los archivos RAW facilitados. Si la API responde correctamente en una ejecución posterior, los datos descargados podrían ser diferentes de los utilizados en el trabajo.

Incluso utilizando los mismos archivos RAW, las métricas de actualidad que dependen de la fecha de ejecución pueden variar.

Adicionalmente, el repositorio incluye el script:

`src/extraccion_miteco_local.py`

Este script permite intentar la extracción de MITECO desde un entorno Python externo a Databricks.

Para ejecutarlo desde la raíz del repositorio:

```bash
python -m pip install requests
python src/extraccion_miteco_local.py
```

El script está preparado para guardar la respuesta en el directorio `raw/miteco/`.

Si la extracción se realiza correctamente y se obtiene una respuesta JSON válida, el archivo deberá subirse al subdirectorio `miteco` del volumen RAW, utilizando el nombre esperado por el notebook.

El funcionamiento del script no se ha verificado mediante una ejecución local satisfactoria y conserva la configuración original de la API.

La petición no incluye la cabecera `Accept: application/json`, por lo que existe la posibilidad de recibir una respuesta en otro formato. Esta limitación se recoge en la memoria.

**No es necesario ejecutar este script para reproducir el trabajo utilizando los archivos RAW proporcionados.**

### 3.7. Capa Bronze

El notebook `01_extraccion_bronze` genera las siguientes tablas Delta:

| Tabla | Registros | Columnas |
|---|---:|---:|
| `bronze_miteco_estaciones` | 11.574 | 45 |
| `bronze_miteco_hist` | 11.463 | 8 |
| `bronze_osm_poi` | 11.371 | 37 |
| `bronze_osm_metadata` | 11.100 | 7 |
| `bronze_overture` | 20.310 | 17 |
| **Total** | **65.818** | **114** |

Se conserva la estructura de los datos de entrada en la medida de lo posible y se incorporan metadatos de trazabilidad:

- `_ingest_ts`: fecha y hora de ingesta.
- `_source_file`: identificación del archivo de origen.

La carga se realiza mediante escritura controlada en Delta, utilizando `overwrite` y `replaceWhere` para el histórico de MITECO.

La idempotencia se comprueba mediante recuentos y comparación del contenido con versiones anteriores de las tablas Delta, excluyendo `_ingest_ts`.

En la lectura de los CSV de OpenStreetMap se utiliza la opción `escape` correspondiente a las comillas dobles del archivo. Esta configuración permite pasar de siete registros interpretados como corruptos a cero, conservando las 11.371 filas de POI.

### 3.8. Perfilado de los datos

El notebook `02_perfilado` analiza las cinco tablas Bronze, incluyendo:

- Número de filas y columnas.
- Tipos de datos.
- Porcentajes de valores nulos y vacíos.
- Número de valores distintos.
- Rangos numéricos y temporales.
- Frecuencias de variables categóricas.
- Patrones de formato.
- Comprobaciones de unicidad, validez, consistencia y actualidad.
- Relaciones entre los conjuntos de datos.

El perfilado identifica 17 hallazgos de calidad:

| Dimensión | Hallazgos |
|---|---:|
| Completitud | 11 |
| Validez | 1 |
| Unicidad | 2 |
| Actualidad | 2 |
| Consistencia | 1 |
| **Total** | **17** |

La exactitud no se mide debido a la ausencia de una referencia independiente.

Los problemas detectados sirven como base para definir las reglas de transformación de la capa Silver.

### 3.9. Capa Silver y cuarentena

El notebook `03_transformacion_silver` aplica 16 reglas de limpieza y transformación.

Las principales operaciones realizadas son:

- Normalización de nombres de columnas a `snake_case`.
- Conversión de los datos a los tipos correspondientes.
- Normalización de textos, precios, códigos postales y fechas.
- Conversión de la fecha de publicación de MITECO a UTC.
- Deduplicación exacta y por clave mediante `Window` y `row_number`.
- Integración de los metadatos de OpenStreetMap.
- Relación entre los datos actuales e históricos de MITECO.
- Validación de coordenadas geográficas.
- Obtención de coordenadas de Overture a partir del centro del `bbox`.
- Tratamiento de registros inválidos mediante cuarentena.
- Incorporación de restricciones Delta, comentarios y etiquetas PII.

No se imputan valores ausentes.

La capa Silver está formada por cuatro tablas:

| Tabla Silver | Registros |
|---|---:|
| `silver_miteco_estaciones` | 11.573 |
| `silver_miteco_hist` | 11.463 |
| `silver_osm_estaciones` | 11.099 |
| `silver_overture_estaciones` | 20.310 |
| **Total** | **54.445** |

Los registros que no pueden corregirse de forma fiable se almacenan en las tablas de cuarentena, conservando las columnas originales, el motivo y la fecha de ingesta.

| Tabla de cuarentena | Registros |
|---|---:|
| `silver_miteco_estaciones_cuarentena` | 1 |
| `silver_osm_estaciones_cuarentena` | 0 |

El único registro enviado a cuarentena corresponde a la estación MITECO con IDEESS 11988, cuyas coordenadas son 0,0.

#### Conciliación de registros

| Concepto | Registros |
|---|---:|
| Registros finales Silver | 54.445 |
| Metadatos OSM integrados en Silver | 11.099 |
| Duplicados eliminados de OSM POI | 272 |
| Duplicados eliminados de OSM metadatos | 1 |
| Registros enviados a cuarentena | 1 |
| **Total conciliado con Bronze** | **65.818** |

La diferencia entre Bronze y Silver se explica por la eliminación de duplicados, el envío de un registro a cuarentena y la integración de los metadatos de OpenStreetMap en su tabla Silver.

Las tablas Silver incorporan cuatro restricciones CHECK y cinco restricciones NOT NULL.

El notebook incluye una prueba de rechazo de un registro con latitud inválida, demostrando el funcionamiento de las restricciones Delta.

### 3.10. Métricas de calidad

El notebook `04_metricas_calidad` calcula 19 métricas de calidad antes y después de las transformaciones y genera la tabla Delta `calidad_metricas`.

Se analizan las siguientes dimensiones:

- Completitud.
- Validez.
- Unicidad.
- Integridad referencial.
- Consistencia.
- Actualidad.

La tabla de métricas contiene la identificación de la tabla y columna analizadas, la dimensión de calidad, la métrica calculada, los valores antes y después de la transformación, su diferencia y la fecha de cálculo.

Las métricas se almacenan en modo `append`, permitiendo conservar el histórico de las ejecuciones.

Se incluyen comprobaciones automáticas mediante `assert` para verificar que las métricas críticas de validez, unicidad y consistencia no empeoran, así como gráficos para visualizar los resultados.

Entre los principales resultados obtenidos destacan:

| Métrica | Bronze | Silver |
|---|---:|---:|
| Unicidad de identificadores OSM POI | 97,61 % | 100 % |
| Unicidad de identificadores OSM metadatos | 99,99 % | 100 % |
| Validez de coordenadas MITECO | 99,99 % | 100 % |
| Validez del formato numérico del gasóleo A | 0 % | 100 % |
| Normalización de rótulos MITECO | 97,47 % | 100 % |
| Normalización de marcas Overture | 6,03 % | 100 % |
| Validez de códigos postales Overture | 96,97 % | 97,10 % |

La mejora del formato numérico del gasóleo A refleja la conversión del texto con coma decimal a un tipo numérico, no una modificación de los precios originales.

La completitud no se mejora mediante imputación y la actualidad se evalúa sin modificar las fechas de origen.

Los resultados completos del perfilado, las reglas de limpieza, la cuarentena y las métricas de calidad se presentan en los notebooks y en la memoria del trabajo.

### 3.11. Comprobación de las tablas

El pipeline genera un total de 12 tablas Delta:

| Tipo de tabla | Número |
|---|---:|
| Bronze | 5 |
| Silver | 4 |
| Cuarentena | 2 |
| Métricas de calidad | 1 |
| **Total** | **12** |

Una vez finalizada la ejecución, se pueden consultar las tablas generadas mediante SQL:

```sql
SHOW TABLES IN workspace.etl_gasolineras;
```

Para comprobar el formato y las características de una tabla Delta:

```sql
DESCRIBE DETAIL
workspace.etl_gasolineras.bronze_miteco_estaciones;
```

Para consultar las métricas de calidad:

```sql
SELECT *
FROM workspace.etl_gasolineras.calidad_metricas;
```

Los notebooks incluyen las salidas guardadas de ejecución como evidencia de los resultados obtenidos.

---

## 4. Parámetros de configuración

La configuración general del entorno se establece en el notebook `00_config`. Los parámetros específicos de extracción de MITECO se encuentran en `01_extraccion_bronze`.

| Parámetro | Valor |
|---|---|
| Catálogo | `workspace` |
| Esquema | `etl_gasolineras` |
| Volumen de datos de entrada | `raw` |
| Volumen auxiliar | `ops` |
| Ruta RAW | `/Volumes/workspace/etl_gasolineras/raw` |
| Ruta OPS | `/Volumes/workspace/etl_gasolineras/ops` |
| Fecha de los datos actuales de referencia | `2026-12-03` |
| Parámetro `fecha_historico` | `2026-11-03` |
| Timeout de la API | 10 segundos |
| Máximo de intentos | 4 |
| Backoff inicial | 1 segundo |
| Umbral de antigüedad de los datos | 365 días |
| Rango de latitud utilizado para validación | 27 a 44 grados |
| Rango de longitud utilizado para validación | −19 a 5 grados |
| Formato de almacenamiento de tablas | Delta |

El parámetro `fecha_historico` permite seleccionar la fecha correspondiente al conjunto de datos histórico de MITECO.

Si se modifica este parámetro, debe disponerse del archivo histórico correspondiente.

Los límites geográficos utilizados constituyen una aproximación rectangular al territorio español, incluyendo Canarias. No equivalen a una validación exacta de las fronteras nacionales.

Para reproducir los resultados de la entrega se deben mantener las fechas de referencia y utilizar los archivos RAW proporcionados, teniendo en cuenta que una respuesta satisfactoria de la API podría actualizar los datos actuales y que las métricas de actualidad pueden variar con la fecha de ejecución.

No se utilizan rutas personales ni credenciales almacenadas en los notebooks.

---

## 5. Estructura del repositorio

```text
ETL_Gasolineras/
├── .databricks/
│   └── commit_outputs
├── Notebooks/
│   ├── 00_config.ipynb
│   ├── 01_extraccion_bronze.ipynb
│   ├── 02_perfilado.ipynb
│   ├── 03_transformacion_silver.ipynb
│   └── 04_metricas_calidad.ipynb
├── src/
│   └── extraccion_miteco_local.py
├── .gitignore
└── README.md
```

| Componente | Descripción |
|---|---|
| `00_config.ipynb` | Configuración del catálogo, esquema, volúmenes y rutas. |
| `01_extraccion_bronze.ipynb` | Extracción, ingesta, trazabilidad e idempotencia. |
| `02_perfilado.ipynb` | Perfilado inicial y diagnóstico de calidad. |
| `03_transformacion_silver.ipynb` | Reglas de limpieza, normalización, restricciones y cuarentena. |
| `04_metricas_calidad.ipynb` | Métricas de calidad antes y después de la transformación. |
| `src/extraccion_miteco_local.py` | Script auxiliar de extracción local de MITECO. |
| `.gitignore` | Exclusión de datos, credenciales y archivos innecesarios. |
| `.databricks/commit_outputs` | Configuración para conservar las salidas de los notebooks. |
| `README.md` | Documentación e instrucciones de ejecución. |

Los archivos de datos se proporcionan mediante OneDrive y no se almacenan directamente en Git.

El repositorio mantiene el historial de contribuciones de ambos integrantes.

La versión correspondiente al Trabajo 1 se identificará mediante la etiqueta `entrega-t1`.

---

**Álvaro Rodriguez Prada e Isaac Parro Capdevila**

CUNEF Universidad · Curso 2026–2027
