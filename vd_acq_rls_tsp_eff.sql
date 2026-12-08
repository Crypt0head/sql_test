-- Virtual dataset: vd_acq_rls_tsp_eff
-- Лист: Эффективность ТСП. Jinja ON. Не вешать RLS на physical Dataset A.
-- Фильтры дашборда: report_month + period_mode.
-- ACL филиала НЕТ — все роли видят все РФ.
-- Сними native-фильтр filial_filter со scope чартов этого листа.

{% set sel_months = filter_values('report_month', remove_filter=True) %}
{% set modes = filter_values('period_mode', remove_filter=True) %}
{% set mode = (modes[0] | lower | trim) if modes else 'month' %}
{% if mode not in ['month', 'ytd', 'quarter'] %}
  {% set mode = 'month' %}
{% endif %}
{% set anchor = (sel_months | sort | last) if sel_months else none %}
{% if anchor %}
  {% set yr = anchor[:4] %}
  {% set mo = anchor[5:7] | int %}
  {% if mode == 'ytd' %}
    {% set period_from = yr ~ '-01' %}
  {% elif mode == 'quarter' %}
    {% set qm = ((mo - 1) // 3) * 3 + 1 %}
    {% set period_from = yr ~ '-' ~ ('%02d' | format(qm)) %}
  {% else %}
    {% set period_from = anchor %}
  {% endif %}
  {% set period_to = anchor %}
{% endif %}

SELECT
    NULLIF(SUBSTRING(BTRIM(CAST(d.report_month AS TEXT)) FROM 1 FOR 7), '') AS report_month,
    NULLIF(BTRIM(CAST(d.snapshot_month_start AS TEXT)), '') AS snapshot_month_start,
    NULLIF(BTRIM(CAST(d.agr_id AS TEXT)), '') AS agr_id,
    NULLIF(BTRIM(CAST(d.d_valid_from AS TEXT)), '') AS d_valid_from,
    NULLIF(BTRIM(CAST(d.d_valid_to AS TEXT)), '') AS d_valid_to,
    NULLIF(BTRIM(CAST(d.inn AS TEXT)), '') AS inn,
    NULLIF(BTRIM(CAST(d.company_name AS TEXT)), '') AS company_name,
    NULLIF(BTRIM(CAST(d.filial_rf AS TEXT)), '') AS filial_rf,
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
    END AS filial_filter,
    CASE
      WHEN COALESCE(CAST(NULLIF(BTRIM(CAST(d.chod AS TEXT)), '') AS NUMERIC), 0) > 0
      THEN 'Клиенты с положительным ЧОД ТЭ'
      WHEN COALESCE(CAST(NULLIF(BTRIM(CAST(d.chod AS TEXT)), '') AS NUMERIC), 0) < 0
      THEN 'Клиенты с отрицательным ЧОД ТЭ'
      ELSE 'Клиенты с 0 ЧОД ТЭ'
    END AS client_bucket,
    -- В таблице DRP числа хранятся текстом; здесь они приводятся к числам,
    -- иначе выгрузка в Excel даёт минусы в кавычках и точку вместо запятой.
    ROUND(CAST(NULLIF(BTRIM(CAST(d.kedr_obshiy_chod AS TEXT)), '') AS NUMERIC), 2) AS kedr_obshiy_chod,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.kedr_obshiy_chod_contrib AS TEXT)), '') AS NUMERIC), 2) AS kedr_obshiy_chod_contrib,
    CAST(ROUND(CAST(NULLIF(BTRIM(CAST(d.tsp_effective AS TEXT)), '') AS NUMERIC)) AS BIGINT) AS tsp_effective,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.commission_from_ops AS TEXT)), '') AS NUMERIC), 2) AS commission_from_ops,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.commission_monthly AS TEXT)), '') AS NUMERIC), 2) AS commission_monthly,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.commission_total AS TEXT)), '') AS NUMERIC), 2) AS commission_total,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.int_component AS TEXT)), '') AS NUMERIC), 2) AS int_component,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.chod AS TEXT)), '') AS NUMERIC), 2) AS chod,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.aur AS TEXT)), '') AS NUMERIC), 2) AS aur,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.amortization AS TEXT)), '') AS NUMERIC), 2) AS amortization,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.fin_result AS TEXT)), '') AS NUMERIC), 2) AS fin_result,
    CAST(ROUND(CAST(NULLIF(BTRIM(CAST(d.retl_cnt AS TEXT)), '') AS NUMERIC)) AS BIGINT) AS retl_cnt,
    CAST(ROUND(CAST(NULLIF(BTRIM(CAST(d.retl_with_term_cnt AS TEXT)), '') AS NUMERIC)) AS BIGINT) AS retl_with_term_cnt,
    CAST(ROUND(CAST(NULLIF(BTRIM(CAST(d.term_cnt AS TEXT)), '') AS NUMERIC)) AS BIGINT) AS term_cnt,
    CAST(ROUND(CAST(NULLIF(BTRIM(CAST(d.active_terms AS TEXT)), '') AS NUMERIC)) AS BIGINT) AS active_terms,
    CAST(ROUND(CAST(NULLIF(BTRIM(CAST(d.active_retl_cnt AS TEXT)), '') AS NUMERIC)) AS BIGINT) AS active_retl_cnt,
    CAST(ROUND(CAST(NULLIF(BTRIM(CAST(d.trx_cnt AS TEXT)), '') AS NUMERIC)) AS BIGINT) AS trx_cnt,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.trx_sum AS TEXT)), '') AS NUMERIC), 2) AS trx_sum,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.acq_pct AS TEXT)), '') AS NUMERIC), 2) AS acq_pct,
    ROUND(CAST(NULLIF(BTRIM(CAST(d.chod_pct AS TEXT)), '') AS NUMERIC), 2) AS chod_pct,
    d.tariff_short,
    d.mcc,
    '{{ mode }}' AS period_mode_applied,
    {% if anchor %}
    '{{ period_from }}' AS period_from,
    '{{ period_to }}' AS period_to,
    '{{ anchor }}' AS anchor_report_month
    {% else %}
    NULL AS period_from,
    NULL AS period_to,
    NULL AS anchor_report_month
    {% endif %}
FROM sbx_da.tmp_shestopalov_acq_fin_version_test AS d
WHERE NULLIF(BTRIM(CAST(d.agr_id AS TEXT)), '') IS NOT NULL
  AND NULLIF(SUBSTRING(BTRIM(CAST(d.report_month AS TEXT)) FROM 1 FOR 7), '') IS NOT NULL
{% if anchor %}
  AND NULLIF(SUBSTRING(BTRIM(CAST(d.report_month AS TEXT)) FROM 1 FOR 7), '') >= '{{ period_from }}'
  AND NULLIF(SUBSTRING(BTRIM(CAST(d.report_month AS TEXT)) FROM 1 FOR 7), '') <= '{{ period_to }}'
{% else %}
  AND NULLIF(SUBSTRING(BTRIM(CAST(d.report_month AS TEXT)) FROM 1 FOR 7), '') = (
    SELECT MAX(NULLIF(SUBSTRING(BTRIM(CAST(report_month AS TEXT)) FROM 1 FOR 7), ''))
    FROM sbx_da.tmp_shestopalov_acq_fin_version_test
  )
{% endif %}
  AND EXISTS (
  SELECT 1
  FROM sbx_da.rls_acq_user u
  JOIN sbx_da.rls_acq_role_sheet s
    ON BTRIM(CAST(s.role AS TEXT)) = BTRIM(CAST(u.role AS TEXT))
  WHERE lower(BTRIM(CAST(u.username AS TEXT))) = lower(BTRIM('{{ current_username() }}'))
    AND BTRIM(CAST(s.tsp_eff AS TEXT)) IN ('1', 'true', 'True', 'Y', 'y')
)
  AND (
  EXISTS (
    SELECT 1
    FROM sbx_da.rls_acq_user u
    WHERE lower(BTRIM(CAST(u.username AS TEXT))) = lower(BTRIM('{{ current_username() }}'))
      AND BTRIM(CAST(u.is_all_filials AS TEXT)) IN ('1', 'true', 'True', 'Y', 'y')
  )
  OR EXISTS (
    SELECT 1
    FROM sbx_da.rls_acq_user_filial f
    WHERE lower(BTRIM(CAST(f.username AS TEXT))) = lower(BTRIM('{{ current_username() }}'))
      AND BTRIM(CAST(f.filial_filter AS TEXT)) = CASE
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
    END
  )
)
