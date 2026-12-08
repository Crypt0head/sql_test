# 2. acq_retl_02_outlet — торговые точки

Общие обозначения (`with imp`, `execute`, `fetch`, псевдонимы таблиц, `join`) — в файле `acq_retl_00_general`.

## Зачем

Собирает таблицу `sandbox_ai.tmp_shestopalov_pt_outlet`: одна строка — одна торговая точка (`retl_id`), по которой были операции в `acq_retl_01_trx`. Здесь решается, к какой группе MCC относится точка, и ставится флаг, что точке меняли MCC. Атрибуты точки — из справочника точек `ods_alpha.scd1_merchants`: в нём одна запись на номер точки `c_nmrc`.

## Ячейка 3. Сборка таблицы

```python
with imp:
    imp.execute("drop table if exists sandbox_ai.tmp_shestopalov_pt_outlet")
    imp.execute("""
create table sandbox_ai.tmp_shestopalov_pt_outlet as
```

- `with imp:` — открываем соединение с Impala.
- `imp.execute("drop table if exists ...")` — удаляем прошлую версию таблицы точек, если она есть.
- `imp.execute("""` — начинаем текст запроса, который создаст таблицу.
- `create table sandbox_ai.tmp_shestopalov_pt_outlet as` — создать таблицу из результата запроса ниже.

### Подзапрос `points` — точки из операций

```sql
with points as (
  select retl_id, inn, count(*) as trx_cnt, min(date_t) as first_trx, max(date_t) as last_trx
  from sandbox_ai.tmp_shestopalov_pt_trx
  group by retl_id, inn
),
```

- `with points as (` — подзапрос `points`: список точек из операций.
- `select retl_id, inn,` — номер точки и ИНН клиента.
- `count(*) as trx_cnt,` — сколько операций у точки, включая отказы.
- `min(date_t) as first_trx, max(date_t) as last_trx` — дата и время первой и последней операции точки за период.
- `from sandbox_ai.tmp_shestopalov_pt_trx` — из таблицы операций.
- `group by retl_id, inn` — одна строка на точку. `inn` стоит в группировке, чтобы попасть в результат; у каждой точки один клиент (проверка `09_lineage_checks`), поэтому строк столько же, сколько точек.
- `),` — конец подзапроса.

### Подзапрос `mcc_trx` — операции точки под каждым MCC

```sql
mcc_trx as (
  select retl_id, mcc_check, count(*) as trx_cnt, min(date_t) as first_trx, max(date_t) as last_trx
  from sandbox_ai.tmp_shestopalov_pt_trx
  where status <> 'R'
  group by retl_id, mcc_check
),
```

- `mcc_trx as (` — подзапрос `mcc_trx`.
- `select retl_id, mcc_check,` — номер точки и MCC из чека.
- `count(*) as trx_cnt,` — сколько операций прошло у точки под этим кодом.
- `min(date_t) as first_trx, max(date_t) as last_trx` — первый и последний чек с этим кодом. По ним видно, когда точка работала под каждым кодом.
- `from sandbox_ai.tmp_shestopalov_pt_trx` — из таблицы операций.
- `where status <> 'R'` — только успешные операции, без отказов. MCC берём по операциям, которые реально прошли.
- `group by retl_id, mcc_check` — одна строка на пару «точка + код».
- `),` — конец подзапроса.

### Подзапрос `mcc` — самый частый код и число кодов

```sql
mcc as (
  select
    retl_id,
    mcc_check,
    row_number() over (partition by retl_id order by trx_cnt desc, mcc_check) as rn,
    count(*) over (partition by retl_id) as mcc_n
  from mcc_trx
),
```

- `mcc as (` — подзапрос `mcc`.
- `select retl_id, mcc_check,` — номер точки и код.
- `row_number() over (partition by retl_id order by trx_cnt desc, mcc_check) as rn,` — нумеруем коды внутри каждой точки (`partition by retl_id`): первым идёт код с наибольшим числом операций (`trx_cnt desc`). Если у двух кодов операций поровну, первым встаёт меньший код (`mcc_check`), чтобы результат не менялся от запуска к запуску. Номер — в поле `rn`; дальше возьмём `rn = 1`.
- `count(*) over (partition by retl_id) as mcc_n` — сколько строк у точки в `mcc_trx`, то есть сколько разных MCC было в её успешных чеках. В отличие от `group by`, `over` не схлопывает строки: число пишется в каждую строку точки.
- `from mcc_trx` — из предыдущего подзапроса.
- `),` — конец подзапроса.

### Подзапрос `mcc_list` — все коды точки одной строкой

```sql
mcc_list as (
  select
    retl_id,
    group_concat(concat(cast(mcc_check as string), ': ', cast(trx_cnt as string),
                        ' (', substr(cast(first_trx as string), 1, 10),
                        ' – ', substr(cast(last_trx as string), 1, 10), ')'), ', ') as mcc_trx_period
  from mcc_trx
  group by retl_id
)
```

- `mcc_list as (` — подзапрос `mcc_list`.
- `select retl_id,` — номер точки.
- `concat(...)` — склеивает куски в одну строку по каждому коду: код, `: `, число операций, ` (`, дата первого чека, ` – `, дата последнего чека, `)`. Получается, например, `5411: 4204 (2026-08-01 – 2026-08-12)`.
- `cast(... as string)` — склеивать можно только строки, поэтому код, число и дату переводим в строку.
- `substr(..., 1, 10)` — из даты-времени `2026-08-01 04:13:18` оставляем первые 10 символов, только дату.
- `group_concat(..., ', ')` — склеивает строки всех кодов точки через запятую: `5411: 4204 (2026-08-01 – 2026-08-12), 5499: 30261 (2026-08-12 – 2026-10-31)`. Порядок кодов в строке Impala не гарантирует.
- `as mcc_trx_period` — имя поля.
- `from mcc_trx` — из подзапроса `mcc_trx`.
- `group by retl_id` — одна строка на точку.
- `)` — конец подзапроса; запятой нет, дальше итоговая выборка.

### Итоговая выборка

```sql
select
  p.retl_id,
  p.inn,
  c.c_inn as owner_inn,
  case when c.c_inn = p.inn then 1 else 0 end as owner_match,
  k.mcc_check as mcc_period,
  m.n_mcc as mcc_outlet,
  k.mcc_n as mcc_cnt_period,
  l.mcc_trx_period,
  case when k.mcc_n > 1 or k.mcc_check <> m.n_mcc then 1 else 0 end as mcc_changed,
  m.c_mrc_profile as mcc_profile,
  m.c_mrc_name_rus as outlet_name,
  m.c_mrc_address_rus as outlet_address,
  substr(m.c_okato, 1, 2) as region_outlet,
  p.trx_cnt,
  p.first_trx,
  p.last_trx
from points p
left join mcc k
  on k.retl_id = p.retl_id
 and k.rn = 1
left join mcc_list l
  on l.retl_id = p.retl_id
left join ods_alpha.scd1_merchants m
  on m.c_nmrc = p.retl_id
left join ods_alpha.scd1_companies c
  on c.n_cmp = m.n_cmp
""")
```

- `select` — поля таблицы точек:
- `p.retl_id,` — номер точки.
- `p.inn,` — ИНН клиента по договору операций.
- `c.c_inn as owner_inn,` — ИНН владельца точки по справочнику точек.
- `case when c.c_inn = p.inn then 1 else 0 end as owner_match,` — 1, если владелец по справочнику тот же, что клиент договора. `case when условие then 1 else 0 end` — «если условие верно, 1, иначе 0». Сейчас совпадает у всех точек, поле оставлено как контроль.
- `k.mcc_check as mcc_period,` — самый частый MCC в успешных чеках за период. По нему точка попадает в группу для сравнения: это код, под которым точка реально работала.
- `m.n_mcc as mcc_outlet,` — текущий MCC точки в справочнике.
- `k.mcc_n as mcc_cnt_period,` — сколько разных MCC было в чеках.
- `l.mcc_trx_period,` — все коды с числом операций и датами.
- `case when k.mcc_n > 1 or k.mcc_check <> m.n_mcc then 1 else 0 end as mcc_changed,` — флаг смены MCC: 1, если в чеках больше одного кода или самый частый код не равен текущему в справочнике.
- `m.c_mrc_profile as mcc_profile,` — профиль точки из справочника (укрупнённая группа вида деятельности).
- `m.c_mrc_name_rus as outlet_name,` — название точки.
- `m.c_mrc_address_rus as outlet_address,` — адрес точки.
- `substr(m.c_okato, 1, 2) as region_outlet,` — регион точки: первые 2 цифры кода ОКАТО, например 45 — Москва, 93 — Тыва.
- `p.trx_cnt, p.first_trx, p.last_trx` — число операций и даты первой и последней операции из `points`.
- `from points p` — основа — точки из операций, псевдоним `p`. Все остальные таблицы присоединяются через `left join`, поэтому ни одна точка не потеряется.
- `left join mcc k` — присоединяем коды точки...
- `on k.retl_id = p.retl_id` — ...по номеру точки...
- `and k.rn = 1` — ...только самый частый код. Если у точки не было ни одной успешной операции, пары не будет, и `mcc_period` останется пустым.
- `left join mcc_list l on l.retl_id = p.retl_id` — присоединяем строку со всеми кодами.
- `left join ods_alpha.scd1_merchants m on m.c_nmrc = p.retl_id` — присоединяем справочник точек по номеру точки.
- `left join ods_alpha.scd1_companies c on c.n_cmp = m.n_cmp` — присоединяем справочник компаний по карточке владельца точки, чтобы получить его ИНН.
- `""")` — конец текста запроса и скобка `execute`.

## Ячейка 4. Проверка

```python
import pandas as pd

pd.set_option("display.max_colwidth", None)
```

- `import pandas as pd` — подключаем библиотеку pandas, в которой тетрадка показывает таблицы.
- `pd.set_option("display.max_colwidth", None)` — не обрезать длинный текст в колонках, чтобы `mcc_trx_period` было видно целиком.

```sql
select count(*) as outlets,
       count(distinct retl_id) as unique_outlets,
       sum(case when mcc_outlet is null then 1 else 0 end) as not_in_merchants,
       sum(owner_match) as owner_match,
       sum(mcc_changed) as mcc_changed,
       sum(case when mcc_period <> mcc_outlet then 1 else 0 end) as mcc_period_not_current,
       sum(case when region_outlet is null or region_outlet = '' then 1 else 0 end) as no_region
from sandbox_ai.tmp_shestopalov_pt_outlet
```

- `count(*) as outlets,` — сколько строк в таблице.
- `count(distinct retl_id) as unique_outlets,` — сколько разных точек. Должно совпасть с `outlets`: одна строка на точку.
- `sum(case when mcc_outlet is null then 1 else 0 end) as not_in_merchants,` — сколько точек не нашлось в справочнике. Приём `sum(case when ... then 1 else 0 end)` считает строки, для которых условие верно.
- `sum(owner_match) as owner_match,` — у скольких точек владелец совпал с клиентом договора.
- `sum(mcc_changed) as mcc_changed,` — скольким точкам меняли MCC.
- `sum(case when mcc_period <> mcc_outlet ...) as mcc_period_not_current,` — у скольких точек самый частый код в чеках не равен текущему.
- `sum(case when region_outlet is null or region_outlet = '' ...) as no_region` — у скольких точек нет региона.
- `from sandbox_ai.tmp_shestopalov_pt_outlet` — из собранной таблицы точек.

Результат запуска на годе: 10 368 точек, все уникальны, все есть в справочнике, у всех владелец совпал с клиентом, MCC менялся у 47, у 12 самый частый код не равен текущему, регион заполнен у всех. На августе–октябре было 7482 точки и 44 смены MCC.

```sql
select retl_id, mcc_period, mcc_outlet, mcc_cnt_period, mcc_trx_period, trx_cnt, first_trx, last_trx
from sandbox_ai.tmp_shestopalov_pt_outlet
where mcc_changed = 1
order by trx_cnt desc
limit 50
```

- `select ...` — показываем коды и даты точки.
- `where mcc_changed = 1` — только точки, которым меняли MCC.
- `order by trx_cnt desc` — сначала точки с наибольшим числом операций.
- `limit 50` — не больше 50 строк.

Как читать `mcc_trx_period`: если периоды кодов идут друг за другом, код сменили, и дата смены — первая дата нового кода. Если пересекаются, оба кода работали одновременно. На первом запуске большинство таких точек — одна сеть: все её точки работали под 5411 с 1 по 12 августа и под 5499 с 12 августа, то есть сеть перекодировали одним днём.

## Вопросы, которые могут задать

**Почему группа по MCC из чеков, а не из справочника?** В справочнике только текущий код. Если точке сменили код посреди периода, по справочнику она попала бы в группу, в которой не работала большую часть времени.

**Почему у некоторых точек `mcc_period` пустой?** У точки были только отказы: успешных чеков нет, код за период определить не из чего.

**Почему `trx_cnt` больше суммы чисел в `mcc_trx_period`?** `trx_cnt` считает все операции, а `mcc_trx_period` — только успешные. Разница — отказы.
