# Шпаргалка: какие источники и по каким полям связываются

Сквозная схема для тетрадок `01`–`06`: откуда берутся данные, по каким полям соединяются таблицы и какие таблицы получаются на выходе.

## Общая схема

Все наши таблицы называются `sandbox_ai.tmp_shestopalov_pt_*`, ниже — коротко `pt_*`.

```text
01  scd1_trx, scd1_base24_fiids, scd1_trx_acq,
    scd1_agreements, scd1_agr_terms, scd1_companies      ──►  pt_trx       операция

02  pt_trx + scd1_merchants, scd1_companies               ──►  pt_outlet    точка
03  pt_trx + scd1_agreements, scd1_companies,
             ЦФТ (ods.scd1_z_*), OCRM (s_org_ext)         ──►  pt_client    клиент
04  pt_trx + scd1_pos_terminals, bmrt_bm_det_device       ──►  pt_terminal  терминал

05  pt_trx + pt_outlet + pt_client + pt_terminal          ──►  pt_mart      операция со всеми атрибутами
06  pt_mart + pt_outlet + pt_client                       ──►  pt_profile   точка с метриками
```

Тетрадка `01` — единственная, которая читает операции из озера. Остальные берут из `pt_trx` список нужных точек, клиентов и терминалов и подтягивают к ним справочники. Поэтому `01` запускается первой, `02`–`04` — в любом порядке после неё, `05` — после `02`–`04`, `06` — после `05`.

## Ключи: одно и то же поле в разных таблицах

| Что это | В источниках | В наших таблицах |
|---|---|---|
| Операция | `scd1_trx.n_trx`, `scd1_trx_acq.n_trx` | `transaction_id` |
| Точка (мерчант) | `scd1_trx.c_nmrc`, `scd1_merchants.c_nmrc` | `retl_id` |
| Терминал | `scd1_trx.c_nter`, `scd1_pos_terminals.c_nter`, `bmrt_bm_det_device.id_device` / `code_device` | `id_pos_terminal` |
| Договор эквайринга | `scd1_agreements.n_agr`, `scd1_trx_acq.n_agr`, `scd1_agr_terms.n_agr` | `n_agr` |
| Компания в процессинге | `scd1_companies.n_cmp` = `scd1_agreements.n_cmp_client` = `scd1_merchants.n_cmp` | — |
| ИНН клиента | `scd1_companies.c_inn`, `ocrm_ul.s_org_ext.x_inn` | `inn` |
| Договор в ЦФТ | `scd1_agreements.abs_agr_id` = `ods.scd1_z_r2_ip_merchants.id` | — |
| Клиент в ЦФТ | `z_r2_ip_merchants.c_cl_org` = `z_client.id` = `z_cl_corp.id` | — |
| Учреждение-эквайер | `scd1_trx.c_fiid_acq` = `scd1_base24_fiids.c_fiid` | — |

Главные мосты между системами:

- **операция → договор → клиент:** `n_trx` → `scd1_trx_acq` → `n_agr` → `scd1_agreements.n_cmp_client` → `scd1_companies.n_cmp` → `c_inn`;
- **процессинг → ЦФТ:** договор `scd1_agreements.abs_agr_id` = `z_r2_ip_merchants.id`;
- **процессинг → OCRM:** только по ИНН, очищенному от лишних символов.

## 01. Операции → `pt_trx`

| Источник | Что берём | Связь | Фильтры |
|---|---|---|---|
| `ods_alpha.scd1_agreements` (`a`) | договоры | — | `acq_class = 'SA'` (торговый эквайринг), не удалён, действовал в месяце |
| `ods_alpha.scd1_companies` (`c`) | ИНН клиента | `c.n_cmp = a.n_cmp_client` (inner) | не удалена |
| `ods_alpha.scd1_agr_terms` | тип терминалов договора | `a.n_agr in (select t.n_agr ...)` | `cf_ter_type = 'P'` (POS), не удалено, действовало в месяце |
| `ods_alpha.scd1_trx` (`t`) | операции | — | дата в месяце, `c_trx_class = 'SA'`, `c_trx_type = 'S01'` (покупка), терминал не пустой, не удалена |
| `ods_alpha.scd1_base24_fiids` | эквайер — РСХБ | `t.c_fiid_acq in (select f.c_fiid ...)` | `c_fiid_grp = 'RSHB'` |
| `ods_alpha.scd1_trx_acq` (`ta`) | связь операции с договором | `ta.n_agr = agr.n_agr` (inner), `ta.n_trx in (trx)` | `min(n_agr)` на операцию; проверено: у каждой операции ровно один договор |

Итог: `trx join trx_agr on n_trx join agr on n_agr`, из версий операции остаётся последняя (`row_number` по `ods_commit_ts`, `rn = 1`). Inner join: операция без подходящего договора не попадает.

## 02. Точки → `pt_outlet`

| Источник | Что берём | Связь | Тип |
|---|---|---|---|
| `pt_trx` | операции: счётчики, MCC из чеков, даты | группировка по `retl_id` | — |
| `ods_alpha.scd1_merchants` (`m`) | текущий MCC (`n_mcc`), название, адрес, профиль, ОКАТО | `m.c_nmrc = retl_id` | left |
| `ods_alpha.scd1_companies` (`c`) | ИНН владельца точки | `c.n_cmp = m.n_cmp` | left |

Внутренние связи: подзапросы `points`, `mcc` (только `rn = 1` — самый частый MCC) и `mcc_list` соединяются по `retl_id`. `owner_match` сравнивает ИНН владельца точки (`c.c_inn`) с ИНН из договора операции (`p.inn`).

## 03. Клиенты → `pt_client`

| Источник | Что берём | Связь | Тип |
|---|---|---|---|
| `pt_trx` | пары ИНН + договор | `distinct inn, n_agr` | — |
| `ods_alpha.scd1_agreements` (`a`) | `abs_agr_id`, дата начала договора | `a.n_agr = f.n_agr` | inner |
| `ods_alpha.scd1_companies` (`c`) | юридический адрес | `c.n_cmp = a.n_cmp_client` | left |
| `ods.scd1_z_r2_ip_merchants` (`m`) | договор в ЦФТ | `m.id = agr.abs_agr_id` | left |
| `ods.scd1_z_client` (`cl`) | ОКАТО (регион) | `cl.id = m.c_cl_org` | left |
| `ods.scd1_z_cl_corp` (`corp`) | ОГРН | `corp.id = m.c_cl_org` | left |
| `ods.scd1_z_form_property` (`fp`) | ОКОПФ | `fp.id = corp.c_forma` | left |
| `ods.scd1_z_depart` (`dep`) | подразделение | `dep.id = m.c_depart` | left |
| `ods.scd1_z_branch` (`br`) | филиал | `br.id = dep.c_filial` | left |
| `ods.scd1_z_okved_period` (`okvp`) | действующий основной ОКВЭД | `okvp.collection_id = cl.c_okved_in_period`, `c_main = '1'`, `c_date_end is null` | left |
| `ods.scd1_z_okved` (`okv`) | код ОКВЭД | `okv.id = okvp.c_okved` | left |
| `ocrm_ul.s_org_ext` | зона ответственности | ИНН: `regexp_replace(x_inn, '[^0-9]', '') = inn`; последняя запись по `created` | left |
| `ods_alpha.scd1_agreements` + `scd1_companies` | первый договор эквайринга (`first_sa`) | `c.n_cmp = a.n_cmp_client`, по ИНН | left |

Итог группируется по `inn`: у клиента может быть несколько договоров, атрибуты берутся через `max()`.

## 04. Терминалы → `pt_terminal`

| Источник | Что берём | Связь | Тип |
|---|---|---|---|
| `ods_alpha.scd1_pos_terminals` (`t`) | даты установки и снятия | `t.c_nter in (select id_pos_terminal from pt_trx)`; последняя установка (`rn = 1`) | — |
| `dwh.bmrt_bm_det_device` | модель устройства | по `id_device`, а если не нашлось — по `code_device` | left, `coalesce` |

Ключ терминала перед сравнением нормализуется с обеих сторон: `regexp_replace(upper(trim(...)), '^0+', '')` — пробелы убираются, буквы переводятся в верхний регистр, ведущие нули отрезаются. Иначе `00012345` и `12345` не совпали бы.

## 05. Витрина → `pt_mart`

| Таблица | Связь | Тип |
|---|---|---|
| `pt_trx` (`f`) | основа: одна строка — одна операция | — |
| `pt_outlet` (`o`) | `o.retl_id = f.retl_id` | left |
| `pt_client` (`c`) | `c.inn = f.inn` | left |
| `pt_terminal` (`t`) | `t.id_pos_terminal = f.id_pos_terminal` | left |

Все join — left, поэтому число строк витрины равно числу операций. Проверено на годе: 85 318 531 = 85 318 531.

## 06. Профиль → `pt_profile`

| Таблица | Связь | Тип |
|---|---|---|
| `pt_mart` | метрики операций, группировка по `retl_id` | — |
| `pt_outlet` (`o`) | признаки точки | основа `attr` |
| `pt_client` (`c`) | признаки клиента | `c.inn = o.inn`, left |
| `agg` + `attr` | метрики и признаки | `retl_id`, inner |
| `codes` | список MCC из чеков | `retl_id`, left |

## Общие правила для источников

- `scd1_` — текущее состояние записи (SCD1): прошлые значения атрибутов не хранятся. Поэтому MCC, регион и ОКВЭД — сегодняшние, а не на дату операции.
- `coalesce(ods_deleted_flg, '0') <> '1'` — исключаем удалённые в источнике записи. Ставится у всех таблиц процессинга.
- Даты в ODS хранятся строками, поэтому периоды задаются строками (`'2026-08-01'`), а в `01` дата приводится к `timestamp`.
- Связь с OCRM идёт только по ИНН, с ЦФТ — через ID договора; общего ID клиента у систем нет.
