CREATE OR REPLACE PROCEDURE db_general.sp_raw_viajefb(
    IN p_max_pct  DECIMAL(8,4)   -- % maximo de filas vivas que se permite marcar (sugerido: 2)
  , IN p_forzar   TINYINT        -- 1 = ignorar la compuerta
)
BEGIN
  -- Instancia 242. BORRADOR pendiente de pruebas (idempotencia, compuerta, revivir, tiempo).
  -- Origen: db_general.viewviajesfb (captura + f_viaje de customers.redeems), productoid = 1.
  -- La vista es pesada (~669 mil filas): se lee UNA vez a tmp_viajefb (llave clientid, fecha);
  -- insercion, compuerta y marcado usan esa foto.
  DECLARE v_inicio       DATETIME     DEFAULT NOW();
  DECLARE v_total_antes  BIGINT       DEFAULT 0;
  DECLARE v_borr_antes   BIGINT       DEFAULT 0;
  DECLARE v_total_desp   BIGINT       DEFAULT 0;
  DECLARE v_borr_desp    BIGINT       DEFAULT 0;
  DECLARE v_vivos        BIGINT       DEFAULT 0;
  DECLARE v_por_marcar   BIGINT       DEFAULT 0;
  DECLARE v_marcados     BIGINT       DEFAULT 0;
  DECLARE v_msg          VARCHAR(128);

  DECLARE EXIT HANDLER FOR SQLEXCEPTION
  BEGIN
    DROP TEMPORARY TABLE IF EXISTS tmp_viajefb;
    DO RELEASE_LOCK('sp_raw_viajefb');
    RESIGNAL;
  END;

  -- 1) Candado: una sola ejecucion a la vez
  IF GET_LOCK('sp_raw_viajefb', 0) <> 1 THEN
      SIGNAL SQLSTATE '45000'
      SET MESSAGE_TEXT = 'sp_raw_viajefb ya se esta ejecutando';
  END IF;

  -- 2) Foto de la vista (una sola lectura)
  DROP TEMPORARY 
  TABLE IF EXISTS tmp_viajefb;
  CREATE TEMPORARY 
  TABLE tmp_viajefb (clientid   BIGINT(20)  NOT NULL
                    , fecha     DATE        NOT NULL
    , PRIMARY KEY (clientid, fecha)
  ) ENGINE = InnoDB;

  INSERT 
  INTO tmp_viajefb (clientid, fecha)
  SELECT DISTINCT v.clientid
       , DATE(v.capdata)
  FROM db_general.viewviajesfb v
  WHERE v.capdata IS NOT NULL
  AND v.clientid > 0;

  -- 3) Cuenta antes
  SELECT COUNT(*)
       , COALESCE(SUM(deletedAt IS NOT NULL), 0)
  INTO v_total_antes
       , v_borr_antes
  FROM db_general.tbl_raw_viajefb;

  -- 4) Insertar nuevos / revivir los que vuelven
  INSERT 
  INTO db_general.tbl_raw_viajefb (clientid, fecha)
  SELECT t.clientid
       , t.fecha
  FROM tmp_viajefb t
  ON DUPLICATE KEY 
  UPDATE deletedAt = NULL;

  -- 5) Cuenta despues
  SELECT COUNT(*)
       , COALESCE(SUM(deletedAt IS NOT NULL), 0)
  INTO v_total_desp
       , v_borr_desp
  FROM db_general.tbl_raw_viajefb;

  SET v_vivos = v_total_desp - v_borr_desp;

  -- 6) Compuerta: cuantos se marcarian
  SELECT COUNT(*)
  INTO v_por_marcar
  FROM db_general.tbl_raw_viajefb r
  WHERE r.deletedAt IS NULL
  AND NOT EXISTS (
       SELECT 1
       FROM tmp_viajefb t
       WHERE t.clientid = r.clientid
       AND t.fecha    = r.fecha
    );

  IF p_forzar <> 1 AND v_vivos > 0 AND v_por_marcar * 100 > v_vivos * p_max_pct THEN
    SET v_msg = CONCAT('BLOQUEADO: marcaria ', v_por_marcar, ' de ', v_vivos
                     , ' vivos (limite ', p_max_pct, '%). Usar p_forzar=1');
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = v_msg;
  END IF;

  -- 7) Marcar los que ya no existen en la vista
  UPDATE db_general.tbl_raw_viajefb r
  SET r.deletedAt = NOW()
  WHERE r.deletedAt IS NULL
  AND NOT EXISTS (
        SELECT 1
        FROM tmp_viajefb t
        WHERE t.clientid = r.clientid
        AND t.fecha    = r.fecha
    );
  SET v_marcados = ROW_COUNT();

  DROP TEMPORARY TABLE IF EXISTS tmp_viajefb;
  DO RELEASE_LOCK('sp_raw_viajefb');

  -- 8) Resultado
  SELECT v_total_desp - v_total_antes          AS nuevos
       , v_borr_antes - v_borr_desp            AS revividos
       , v_marcados                            AS marcados
       , v_vivos - v_marcados                  AS vivos_final
       , TIMESTAMPDIFF(SECOND, v_inicio, NOW()) AS segundos;
END