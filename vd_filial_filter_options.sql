-- Virtual dataset: vd_filial_filter_options
-- Native filter «Региональный филиал». Jinja ON.
-- ГО видит все РФ; РФ — только свои. Без этого КМ увидит чужие имена в списке.

SELECT DISTINCT
    CASE
      WHEN COALESCE(
             NULLIF(NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), ''), '<NULL>'),
             'Нет информации'
           ) IN ('РФ', 'Нет информации')
      THEN 'ЦРМБ'
      WHEN COALESCE(
             NULLIF(NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), ''), '<NULL>'),
             'Нет информации'
           ) ILIKE '%санкт-петербург%'
        OR COALESCE(
             NULLIF(NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), ''), '<NULL>'),
             'Нет информации'
           ) ILIKE '%санкт петербург%'
      THEN 'Санкт-Петербургский РФ'
      ELSE COALESCE(
             NULLIF(NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), ''), '<NULL>'),
             'Нет информации'
           )
    END AS filial_filter
FROM sbx_da.tmp_shestopalov_acq_fin_version_test AS d
WHERE NULLIF(BTRIM(CAST(d.agr_id AS TEXT)), '') IS NOT NULL
  AND CASE
      WHEN COALESCE(
             NULLIF(NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), ''), '<NULL>'),
             'Нет информации'
           ) IN ('РФ', 'Нет информации')
      THEN 'ЦРМБ'
      WHEN COALESCE(
             NULLIF(NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), ''), '<NULL>'),
             'Нет информации'
           ) ILIKE '%санкт-петербург%'
        OR COALESCE(
             NULLIF(NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), ''), '<NULL>'),
             'Нет информации'
           ) ILIKE '%санкт петербург%'
      THEN 'Санкт-Петербургский РФ'
      ELSE COALESCE(
             NULLIF(NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), ''), '<NULL>'),
             'Нет информации'
           )
    END IN (
    SELECT a.filial_filter
    FROM sbx_da.rls_acq_access a
    WHERE a.username_lc = lower(BTRIM('{{ current_username() }}'))
  )
ORDER BY 1
