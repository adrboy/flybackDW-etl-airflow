SELECT (SELECT COUNT(*)
        FROM   db_general.tbl_raw_viajefb
        WHERE  deletedAt IS NULL)                      AS raw_vivos
     , (SELECT COUNT(*)
        FROM  (SELECT DISTINCT clientid, DATE(capdata)
               FROM   db_general.viewviajesfb
               WHERE  capdata IS NOT NULL
                 AND  clientid > 0) x)                 AS pares_en_vista;






CALL sp_raw_viajefb(2, 0);   -- 1.ª: nuevos ≈ 669,2xx (669,217 al perfil + lo de hoy); revividos 0; marcados 0
CALL sp_raw_viajefb(2, 0);   -- 2.ª: todo en 0 (idempotente)

UPDATE db_general.tbl_raw_viajefb 
SET deletedAt = NOW() 
ORDER BY clientid, fecha 
LIMIT 1;

CALL sp_raw_viajefb(2, 0);   -- revividos = 1

INSERT 
INTO db_general.tbl_raw_viajefb (clientid, fecha) 
VALUES (2000000000, '2000-01-01');

CALL sp_raw_viajefb(0, 0);   -- ERROR 'BLOQUEADO: marcaria 1 de ... vivos (limite 0%)'
CALL sp_raw_viajefb(2, 0);   -- marcados = 1

DELETE 
FROM db_general.tbl_raw_viajefb 
WHERE clientid = 2000000000;