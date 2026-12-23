-- ======================================================================
-- ETL Gasolineras · Trabajo 2
-- Consultas SQL de las cinco preguntas de negocio sobre la capa Gold
-- ======================================================================
-- Son las consultas que ejecuta el notebook 08_consultas_negocio.
-- En el notebook, el catálogo, el esquema y la fecha de proceso llegan como
-- parámetros del Job. Aquí aparecen con los valores de la entrega:
--   catálogo = workspace, esquema = etl_gasolineras, fecha_proceso = 2026-12-03
--
-- Hay que ejecutar antes el Job ETL_Gasolineras (o los notebooks 01, 03, 05,
-- 06 y 08). Los resultados y su interpretación están en las salidas del 08.
--
-- Recordatorios del modelo:
--   - Grano de fact_precios: una fila por estación, fecha y carburante.
--     Para contar gasolineras se usa COUNT(DISTINCT ideess).
--   - El precio en €/litro no es aditivo: AVG, MIN y MAX, nunca SUM.
--   - Los precios nulos se conservan: AVG y COUNT(precio_eur_litro) los ignoran.
-- ======================================================================

USE CATALOG workspace;
USE SCHEMA etl_gasolineras;


-- ----------------------------------------------------------------------
-- Pregunta 1 · ¿Cómo varían los precios por provincia?   (08, apartado 2)
-- Precio medio por provincia y carburante en la fecha de proceso.
-- ----------------------------------------------------------------------
SELECT e.id_ccaa,
       e.provincia,
       c.nombre AS carburante,
       COUNT(f.precio_eur_litro) AS precios_informados,
       ROUND(AVG(f.precio_eur_litro), 3) AS precio_medio,
       MIN(f.precio_eur_litro) AS precio_minimo,
       MAX(f.precio_eur_litro) AS precio_maximo
FROM fact_precios f
JOIN dim_estacion e ON f.sk_estacion = e.sk_estacion
JOIN dim_carburante c ON f.sk_carburante = c.sk_carburante
JOIN dim_fecha d ON f.sk_fecha = d.sk_fecha
WHERE d.fecha = '2026-12-03'
GROUP BY e.id_ccaa, e.provincia, c.nombre
ORDER BY carburante, precio_medio DESC;


-- ----------------------------------------------------------------------
-- Pregunta 2 · ¿Cómo evolucionan los precios entre el 03/11 y el 03/12?
-- (08, apartado 3) Función de ventana LAG.
-- ----------------------------------------------------------------------

-- 2.1 Precio medio por fecha y carburante, todas las estaciones.
-- En el 08 este resultado se guarda como vista temporal desde PySpark
-- (createOrReplaceTempView); aquí se crea con CREATE TEMP VIEW.
CREATE OR REPLACE TEMP VIEW medias_por_fecha AS
SELECT d.fecha,
       c.nombre AS carburante,
       COUNT(f.precio_eur_litro) AS precios_informados,
       AVG(f.precio_eur_litro) AS precio_medio
FROM fact_precios f
JOIN dim_fecha d ON f.sk_fecha = d.sk_fecha
JOIN dim_carburante c ON f.sk_carburante = c.sk_carburante
GROUP BY d.fecha, c.nombre;

-- 2.2 Diferencia con la fecha anterior, en €/l y en %.
SELECT fecha,
       carburante,
       precios_informados,
       ROUND(precio_medio, 3) AS precio_medio,
       ROUND(precio_medio - LAG(precio_medio) OVER (PARTITION BY carburante ORDER BY fecha), 3)
           AS diferencia_eur,
       ROUND(100 * (precio_medio / LAG(precio_medio) OVER (PARTITION BY carburante ORDER BY fecha) - 1), 2)
           AS diferencia_pct
FROM medias_por_fecha
ORDER BY carburante, fecha;

-- 2.3 Solo las estaciones con precio de ese carburante en todas las fechas.
-- En el 08 este filtro se hace con PySpark (groupBy + count + left_semi);
-- esta es su traducción a SQL.
CREATE OR REPLACE TEMP VIEW fact_estaciones_comunes AS
SELECT f.*
FROM fact_precios f
LEFT SEMI JOIN (
    SELECT ideess, codigo_carburante
    FROM (
        SELECT ideess, codigo_carburante, COUNT(*) AS n
        FROM fact_precios
        WHERE precio_eur_litro IS NOT NULL
        GROUP BY ideess, codigo_carburante
    )
    WHERE n = (SELECT COUNT(DISTINCT fecha) FROM fact_precios)
) comunes
ON f.ideess = comunes.ideess
AND f.codigo_carburante = comunes.codigo_carburante;

CREATE OR REPLACE TEMP VIEW medias_por_fecha AS
SELECT d.fecha,
       c.nombre AS carburante,
       COUNT(f.precio_eur_litro) AS precios_informados,
       AVG(f.precio_eur_litro) AS precio_medio
FROM fact_estaciones_comunes f
JOIN dim_fecha d ON f.sk_fecha = d.sk_fecha
JOIN dim_carburante c ON f.sk_carburante = c.sk_carburante
GROUP BY d.fecha, c.nombre;

SELECT fecha,
       carburante,
       precios_informados,
       ROUND(precio_medio, 3) AS precio_medio,
       ROUND(precio_medio - LAG(precio_medio) OVER (PARTITION BY carburante ORDER BY fecha), 3)
           AS diferencia_eur,
       ROUND(100 * (precio_medio / LAG(precio_medio) OVER (PARTITION BY carburante ORDER BY fecha) - 1), 2)
           AS diferencia_pct
FROM medias_por_fecha
ORDER BY carburante, fecha;


-- ----------------------------------------------------------------------
-- Pregunta 3 · ¿Cómo se distribuyen geográficamente las estaciones?
-- (08, apartado 4) Estaciones distintas con precio en la fecha de proceso.
-- ----------------------------------------------------------------------

-- 3.1 Total de estaciones.
SELECT COUNT(DISTINCT f.ideess) AS estaciones
FROM fact_precios f
JOIN dim_fecha d ON f.sk_fecha = d.sk_fecha
WHERE d.fecha = '2026-12-03';

-- 3.2 Estaciones por provincia.
SELECT e.id_ccaa,
       COALESCE(e.provincia, 'Desconocida') AS provincia,
       COUNT(DISTINCT f.ideess) AS estaciones
FROM fact_precios f
JOIN dim_estacion e ON f.sk_estacion = e.sk_estacion
JOIN dim_fecha d ON f.sk_fecha = d.sk_fecha
WHERE d.fecha = '2026-12-03'
GROUP BY e.id_ccaa, COALESCE(e.provincia, 'Desconocida')
ORDER BY estaciones DESC;


-- ----------------------------------------------------------------------
-- Pregunta 4 · ¿Qué diferencias de cobertura y calidad hay entre proveedores?
-- (08, apartado 5) Consulta sobre la tabla de consumo gold_cobertura_fuentes,
-- que crea el 08 (apartado 1) con PySpark a partir de las tablas Silver:
-- una fila por proveedor.
-- ----------------------------------------------------------------------
SELECT proveedor,
       origen_rotulo,
       n_registros,
       n_con_coordenadas,
       ROUND(100 * n_con_coordenadas / n_registros, 2) AS pct_con_coordenadas,
       n_con_rotulo,
       ROUND(100 * n_con_rotulo / n_registros, 2) AS pct_con_rotulo,
       n_rotulos_distintos,
       n_editados_hace_mas_de_un_anio,
       ROUND(100 * n_editados_hace_mas_de_un_anio / n_registros, 2) AS pct_editados_hace_mas_de_un_anio
FROM gold_cobertura_fuentes
ORDER BY n_registros DESC;


-- ----------------------------------------------------------------------
-- Pregunta 5 · ¿Qué rótulos tienen los precios más competitivos?
-- (08, apartado 6)
-- ----------------------------------------------------------------------

-- 5.1 Precio medio por rótulo y carburante, rótulos con al menos 100 precios.
-- En el 08 el filtro y el orden se aplican con PySpark sobre el resultado
-- (filter y orderBy); aquí, con una subconsulta.
SELECT *
FROM (
    SELECT e.rotulo_norm AS rotulo,
           c.nombre AS carburante,
           COUNT(f.precio_eur_litro) AS precios_informados,
           ROUND(AVG(f.precio_eur_litro), 3) AS precio_medio
    FROM fact_precios f
    JOIN dim_estacion e ON f.sk_estacion = e.sk_estacion
    JOIN dim_carburante c ON f.sk_carburante = c.sk_carburante
    JOIN dim_fecha d ON f.sk_fecha = d.sk_fecha
    WHERE d.fecha = '2026-12-03'
    GROUP BY e.rotulo_norm, c.nombre
)
WHERE precios_informados >= 100
ORDER BY carburante, precio_medio;

-- 5.2 SCD tipo 2: rótulo de la versión vigente en la fecha del precio
-- frente al rótulo de la versión actual de la misma estación.
SELECT COUNT(*) AS precios,
       SUM(CASE WHEN e_precio.rotulo_norm <=> e_actual.rotulo_norm THEN 0 ELSE 1 END)
           AS precios_con_otro_rotulo_actual,
       COUNT(DISTINCT CASE WHEN NOT (e_precio.rotulo_norm <=> e_actual.rotulo_norm)
                           THEN f.ideess END) AS estaciones_con_cambio_de_rotulo
FROM fact_precios f
JOIN dim_estacion e_precio ON f.sk_estacion = e_precio.sk_estacion
JOIN dim_estacion e_actual ON f.ideess = e_actual.ideess AND e_actual.es_actual;

-- 5.3 Escenario simulado (no es un cambio real): cambio de rótulo de la
-- estación 1 en la tabla aislada dim_estacion_scd2_demo. Estos precios no
-- se enlazan con la dimensión simulada en fact_precios.
SELECT f.ideess,
       f.fecha,
       c.nombre AS carburante,
       f.precio_eur_litro,
       demo.rotulo_norm AS rotulo_en_la_fecha_del_precio,
       actual.rotulo_norm AS rotulo_actual,
       demo.es_simulado AS version_simulada
FROM fact_precios f
JOIN dim_estacion_scd2_demo demo
  ON f.ideess = demo.ideess
 AND f.fecha BETWEEN demo.valido_desde AND demo.valido_hasta
JOIN dim_estacion_scd2_demo actual
  ON f.ideess = actual.ideess AND actual.es_actual
JOIN dim_carburante c ON f.sk_carburante = c.sk_carburante
ORDER BY f.fecha, carburante;
