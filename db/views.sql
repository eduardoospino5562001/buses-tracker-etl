-- Vistas para dashboard en Power BI
-- Se ejecutan automáticamente al iniciar MySQL

-- Vista 1: Última posición de cada bus (para mapa en tiempo real)
CREATE OR REPLACE VIEW v_ultima_posicion AS
SELECT 
    bus_id,
    ruta,
    latitud,
    longitud,
    velocidad,
    timestamp,
    ROW_NUMBER() OVER (PARTITION BY bus_id ORDER BY timestamp DESC) AS rn
FROM posiciones_bus;

-- Vista 2: Resumen por ruta (velocidad promedio, total registros)
CREATE OR REPLACE VIEW v_resumen_ruta AS
SELECT 
    ruta,
    COUNT(*) AS total_registros,
    ROUND(AVG(velocidad), 1) AS vel_promedio,
    MAX(velocidad) AS vel_maxima,
    MIN(velocidad) AS vel_minima,
    MAX(timestamp) AS ultima_actualizacion
FROM posiciones_bus
GROUP BY ruta;

-- Vista 3: Registros por minuto (para gráfico de actividad)
CREATE OR REPLACE VIEW v_actividad_minuto AS
SELECT 
    DATE_FORMAT(timestamp, '%Y-%m-%d %H:%i:00') AS minuto,
    COUNT(*) AS mensajes,
    ROUND(AVG(velocidad), 1) AS vel_promedio
FROM posiciones_bus
GROUP BY minuto
ORDER BY minuto DESC;
