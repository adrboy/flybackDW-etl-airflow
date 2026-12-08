
SELECT TABLE_NAME
FROM   INFORMATION_SCHEMA.VIEWS
WHERE  TABLE_SCHEMA = 'db_general'
  AND  TABLE_NAME LIKE 'viewviajes%'; 

SELECT (SELECT COUNT(*)
        FROM   db_general.tbl_raw_viajeml
        WHERE  deletedAt IS NULL)                      AS raw_vivos
     , (SELECT COUNT(*)
        FROM  (SELECT DISTINCT clientid, DATE(capdata)
               FROM   db_general.viewviajesml
               WHERE  capdata IS NOT NULL
                 AND  clientid > 0) x)                 AS pares_en_vista;

SELECT COUNT(DISTINCT v.clientid) AS clientes_viaje_sin_raw_clientes
FROM   db_general.tbl_raw_viajeml v
WHERE  v.deletedAt IS NULL
  AND  NOT EXISTS (SELECT 1
                   FROM   db_general.tbl_raw_clientsml c
                   WHERE  c.clientid = v.clientid);


CALL db_general.sp_raw_viajeml(2, 0);    -- 1.ª: nuevos ≈ 1,446 (1,447 pares menos la fila de clientid cero o negativo)
CALL db_general.sp_raw_viajeml(2, 0);    -- 2.ª: todo en 0

UPDATE db_general.tbl_raw_viajeml 
SET deletedAt = NOW() 
ORDER BY clientid, fecha LIMIT 1;
CALL sp_raw_viajeml(2, 0);    -- revividos = 1

INSERT 
INTO db_general.tbl_raw_viajeml (clientid, fecha) 
VALUES (2000000000, '2000-01-01');
CALL sp_raw_viajeml(0, 0);    -- ERROR 'BLOQUEADO: marcaria 1 de ... vivos (limite 0%)'
CALL sp_raw_viajeml(2, 0);    -- marcados = 1
DELETE 
FROM db_general.tbl_raw_viajeml 
WHERE clientid = 2000000000;