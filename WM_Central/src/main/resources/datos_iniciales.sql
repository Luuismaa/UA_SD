-- Datos iniciales de la BD de WM_Central.
-- Solo se ejecuta la PRIMERA vez que arranca la Central (cuando la tabla operario está vacía).
-- Desde la R2 aquí NO hay estaciones: cada WS se da de alta ella misma en WM_Registry
-- (POST /estaciones), que la guarda en la tabla estacion con registrada = 1.
-- Para añadir operarios después, sin recompilar:
--   sqlite3 central.db "INSERT INTO operario(id, nombre) VALUES ('FO-11', 'Nombre');"
-- Formato: una sentencia por bloque terminada en ';' (no usar ';' dentro de los textos).

INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-01', 'Ana García');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-02', 'Carlos López');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-03', 'Lucía Martín');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-04', 'Javier Ruiz');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-05', 'Marta Sánchez');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-06', 'Pablo Gómez');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-07', 'Elena Torres');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-08', 'Diego Navarro');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-09', 'Sara Romero');
INSERT OR IGNORE INTO operario (id, nombre) VALUES ('FO-10', 'Hugo Molina');
