-- Tabla que guarda las posiciones GPS de los buses
CREATE TABLE IF NOT EXISTS posiciones_bus (
    id INT AUTO_INCREMENT PRIMARY KEY,
    bus_id VARCHAR(10) NOT NULL,
    ruta VARCHAR(100),
    latitud DECIMAL(9,6) NOT NULL,
    longitud DECIMAL(9,6) NOT NULL,
    velocidad DECIMAL(5,1),
    timestamp DATETIME NOT NULL
);
