


SELECT 'bb' AS vista, productoid, COUNT(*) AS filas 
FROM db_general.viewviajesbb 
GROUP BY productoid
UNION ALL
SELECT 'fb', productoid, COUNT(*) 
FROM db_general.viewviajesfb 
GROUP BY productoid
UNION ALL
SELECT 'ml', productoid, COUNT(*) 
FROM db_general.viewviajesml 
GROUP BY productoid;



# Consulta global de la instancia 242

SELECT COUNT(*)                            AS filas
     , COUNT(DISTINCT clientid)            AS clientes
     , COUNT(DISTINCT clientid, DATE(capdata)) AS pares_distintos    
     , MIN(capdata)                        AS min_fecha
     , MAX(capdata)                        AS max_fecha
FROM   db_general.viewviajesfb
WHERE  capdata IS NOT NULL;


SELECT COUNT(*)                            AS filas
     , COUNT(DISTINCT clientid)            AS clientes
     , COUNT(DISTINCT clientid, DATE(capdata)) AS pares_distintos
     , MIN(capdata)                        AS min_fecha
     , MAX(capdata)                        AS max_fecha
FROM   db_general.viewviajesml
WHERE  capdata IS NOT NULL;


SELECT COUNT(*)                            AS filas
     , COUNT(DISTINCT clientid)            AS clientes
     , COUNT(DISTINCT clientid, DATE(capdata)) AS pares_distintos
     , MIN(capdata)                        AS min_fecha
     , MAX(capdata)                        AS max_fecha
FROM   db_general.viewviajesbb
WHERE  capdata IS NOT NULL;