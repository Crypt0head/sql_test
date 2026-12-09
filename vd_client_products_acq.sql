-- Virtual dataset: vd_clientproducts_acq / vd_client_products_acq
-- Таблица «Продукты и рекомендации». Зерно: ИНН × месяц.
-- Роль как у vd_acq_rls_clients: лист clients + срез филиала.
-- Источник: sbx_da.tmp_shestopalov_acq_fin_version_test
-- Jinja ON. Фильтр месяца дашборда можно оставить (колонка report_month).
-- Фильтр period_mode с этого чарта снять: колонки периода нет.

WITH base AS (
    SELECT
        NULLIF(SUBSTRING(BTRIM(CAST(d.report_month AS TEXT)) FROM 1 FOR 7), '') AS report_month,
        NULLIF(BTRIM(CAST(d.inn AS TEXT)), '') AS inn,
        NULLIF(BTRIM(CAST(d.company_name AS TEXT)), '') AS company_name,
        NULLIF(BTRIM(CAST(d.recommended_products AS TEXT)), '') AS recommended_products,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.rko AS TEXT)), '') AS NUMERIC), 0) AS rko,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.accounting AS TEXT)), '') AS NUMERIC), 0) AS accounting,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.business_cards AS TEXT)), '') AS NUMERIC), 0) AS business_cards,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.credit AS TEXT)), '') AS NUMERIC), 0) AS credit,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.dbo AS TEXT)), '') AS NUMERIC), 0) AS dbo,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.deposit AS TEXT)), '') AS NUMERIC), 0) AS deposit,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.insurance AS TEXT)), '') AS NUMERIC), 0) AS insurance,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.loyalty_program AS TEXT)), '') AS NUMERIC), 0) AS loyalty_program,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.nmo AS TEXT)), '') AS NUMERIC), 0) AS nmo,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.nso AS TEXT)), '') AS NUMERIC), 0) AS nso,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.pravocard AS TEXT)), '') AS NUMERIC), 0) AS pravocard,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.salary_project AS TEXT)), '') AS NUMERIC), 0) AS salary_project,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.self_inkass AS TEXT)), '') AS NUMERIC), 0) AS self_inkass,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.service_package AS TEXT)), '') AS NUMERIC), 0) AS service_package,
        COALESCE(CAST(NULLIF(BTRIM(CAST(d.sms_info AS TEXT)), '') AS NUMERIC), 0) AS sms_info,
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
        COALESCE(
            NULLIF(NULLIF(BTRIM(CAST(d.ssp_ocrm AS TEXT)), ''), '<NULL>'),
            'Нет данных'
        ) AS ssp_ocrm_filter,
        NULLIF(BTRIM(CAST(d.tariff_short AS TEXT)), '') AS tariff_short
    FROM sbx_da.tmp_shestopalov_acq_fin_version_test AS d
    WHERE NULLIF(BTRIM(CAST(d.inn AS TEXT)), '') IS NOT NULL
      AND NULLIF(SUBSTRING(BTRIM(CAST(d.report_month AS TEXT)) FROM 1 FOR 7), '') IS NOT NULL
      AND lower(BTRIM('{{ current_username() }}')) IN (
  SELECT lower(BTRIM(CAST(u.username AS TEXT)))
  FROM sbx_da.rls_acq_user u
  JOIN sbx_da.rls_acq_role_sheet s
    ON BTRIM(CAST(s.role AS TEXT)) = BTRIM(CAST(u.role AS TEXT))
  WHERE BTRIM(CAST(s.clients AS TEXT)) IN ('1', 'true', 'True', 'Y', 'y')
      )
      AND (
        lower(BTRIM('{{ current_username() }}')) IN (
    SELECT lower(BTRIM(CAST(u.username AS TEXT)))
    FROM sbx_da.rls_acq_user u
    WHERE BTRIM(CAST(u.is_all_filials AS TEXT)) IN ('1', 'true', 'True', 'Y', 'y')
        )
        OR CASE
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
    SELECT BTRIM(CAST(f.filial_filter AS TEXT))
    FROM sbx_da.rls_acq_user_filial f
    WHERE lower(BTRIM(CAST(f.username AS TEXT))) = lower(BTRIM('{{ current_username() }}'))
        )
      )
),
labeled AS (
    SELECT
        report_month,
        inn,
        company_name,
        recommended_products,
        filial_filter,
        ssp_ocrm_filter,
        tariff_short,
        CONCAT_WS(
            ', ',
            CASE WHEN rko = 1 THEN 'РКО' END,
            CASE WHEN accounting = 1 THEN 'Бухгалтерия' END,
            CASE WHEN business_cards = 1 THEN 'Бизнес-карта' END,
            CASE WHEN credit = 1 THEN 'Кредиты' END,
            CASE WHEN dbo = 1 THEN 'ДБО' END,
            CASE WHEN deposit = 1 THEN 'Депозиты' END,
            CASE WHEN insurance = 1 THEN 'Страхование' END,
            CASE WHEN loyalty_program = 1 THEN 'Программа лояльности' END,
            CASE WHEN nmo = 1 THEN 'МНО' END,
            CASE WHEN nso = 1 THEN 'НСО' END,
            CASE WHEN pravocard = 1 THEN 'Правокард' END,
            CASE WHEN salary_project = 1 THEN 'Зарплатный проект' END,
            CASE WHEN self_inkass = 1 THEN 'Самоинкассация' END,
            CASE WHEN service_package = 1 THEN 'Сервис пэкэдж' END,
            CASE WHEN sms_info = 1 THEN 'СМС-инфо' END
        ) AS client_products
    FROM base
)
SELECT
    report_month,
    inn,
    MAX(company_name) AS company_name,
    MAX(NULLIF(BTRIM(client_products), '')) AS client_products,
    MAX(recommended_products) AS recommended_products,
    MAX(filial_filter) AS filial_filter,
    MAX(ssp_ocrm_filter) AS ssp_ocrm_filter,
    MAX(tariff_short) AS tariff_short
FROM labeled
GROUP BY
    report_month,
    inn
;
