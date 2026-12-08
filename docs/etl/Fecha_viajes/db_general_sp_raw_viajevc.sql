CREATE OR REPLACE 
PROCEDURE db_general.sp_raw_viajevc(
    IN p_max_pct  DECIMAL(8,4)   -- % maximo de filas vivas que se permite marcar (sugerido: 2)
  , IN p_forzar   TINYINT        -- 1 = ignorar la compuerta
)
BEGIN
  -- Instancia 240. BORRADOR pendiente de pruebas (idempotencia, compuerta, revivir).
  -- Origen: db_general.viewviajesvc (vtw.p_data: tradedid, capdata), productoid = 4.
  -- El clientid es el tradedid: un contrato (worldid) puede tener varios trades.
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
    DO RELEASE_LOCK('sp_raw_viajevc');
    RESIGNAL;
  END;

  -- 1) Candado: una sola ejecucion a la vez
  IF GET_LOCK('sp_raw_viajevc', 0) <> 1 THEN
    SIGNAL SQLSTATE '45000'
      SET MESSAGE_TEXT = 'sp_raw_viajevc ya se esta ejecutando';
  END IF;

  -- 2) Cuenta antes
  SELECT COUNT(*)
       , COALESCE(SUM(deletedAt IS NOT NULL), 0)
    INTO v_total_antes
       , v_borr_antes
  FROM db_general.tbl_raw_viajevc;

  -- 3) Insertar nuevos / revivir los que vuelven
  INSERT INTO db_general.tbl_raw_viajevc (clientid, fecha)
  SELECT DISTINCT v.clientid
       , DATE(v.capdata)
  FROM db_general.viewviajesvc v
  WHERE v.capdata IS NOT NULL
    AND v.clientid > 0
  ON DUPLICATE KEY UPDATE deletedAt = NULL;

  -- 4) Cuenta despues
  SELECT COUNT(*)
       , COALESCE(SUM(deletedAt IS NOT NULL), 0)
    INTO v_total_desp
       , v_borr_desp
  FROM db_general.tbl_raw_viajevc;

  SET v_vivos = v_total_desp - v_borr_desp;

  -- 5) Compuerta: cuantos se marcarian
  SELECT COUNT(*)
    INTO v_por_marcar
  FROM db_general.tbl_raw_viajevc r
  WHERE r.deletedAt IS NULL
    AND NOT EXISTS (
        SELECT 1
        FROM db_general.viewviajesvc v
        WHERE v.clientid = r.clientid
          AND DATE(v.capdata) = r.fecha
    );

  IF p_forzar <> 1
     AND v_vivos > 0
     AND v_por_marcar * 100 > v_vivos * p_max_pct THEN
    SET v_msg = CONCAT('BLOQUEADO: marcaria ', v_por_marcar, ' de ', v_vivos
                     , ' vivos (limite ', p_max_pct, '%). Usar p_forzar=1');
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = v_msg;
  END IF;

  -- 6) Marcar los que ya no existen en la vista
  UPDATE db_general.tbl_raw_viajevc r
  SET r.deletedAt = NOW()
  WHERE r.deletedAt IS NULL
    AND NOT EXISTS (
        SELECT 1
        FROM db_general.viewviajesvc v
        WHERE v.clientid = r.clientid
          AND DATE(v.capdata) = r.fecha
    );
  SET v_marcados = ROW_COUNT();

  DO RELEASE_LOCK('sp_raw_viajevc');

  -- 7) Resultado
  SELECT v_total_desp - v_total_antes          AS nuevos
       , v_borr_antes - v_borr_desp            AS revividos
       , v_marcados                            AS marcados
       , v_vivos - v_marcados                  AS vivos_final
       , TIMESTAMPDIFF(SECOND, v_inicio, NOW()) AS segundos;
END