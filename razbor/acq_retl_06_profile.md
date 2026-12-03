# 6. acq_retl_06_profile — профиль точки

Общие обозначения (`with imp`, `execute`, `fetch`, псевдонимы таблиц, `join`) — в файле `acq_retl_00_general`.

## Зачем

Собирает таблицу `sandbox_ai.tmp_shestopalov_pt_profile`: одна строка — одна торговая точка, в ней показатели её операций за период и признаки, по которым точка попадает в группы для сравнения. Это вход для анализа: на профиле строятся сравнения точки с похожими точками и поиск подозрительных.

Источники — наши таблицы: витрина `tmp_shestopalov_pt_mart` (операции), точки `tmp_shestopalov_pt_outlet`, клиенты `tmp_shestopalov_pt_client`.

## Ячейка 3. Сборка профиля

```python
with imp:
    imp.execute("drop table if exists sandbox_ai.tmp_shestopalov_pt_profile")
    imp.execute("""
create table sandbox_ai.tmp_shestopalov_pt_profile as
```

- `with imp:` — открываем соединение.
- `imp.execute("drop table if exists ...")` — удаляем прошлую версию профиля.
- `create table sandbox_ai.tmp_shestopalov_pt_profile as` — создаём профиль из результата запроса.

### Подзапрос `trx` — операции с подготовленными полями

```sql
with trx as (
  select
    retl_id,
    sum_t,
    date_t,
    card_bin,
    mcc_check,
    mcc_mismatch,
    case when status <> 'R' then 1 else 0 end as is_success,
    unix_timestamp(date_t)
      - unix_timestamp(lag(date_t) over (partition by retl_id order by date_t, transaction_id)) as time_diff_sec
  from sandbox_ai.tmp_shestopalov_pt_mart
),
```

- `with trx as (` — подзапрос `trx`: каждая операция с полями, которые нужны для показателей.
- `retl_id, sum_t, date_t, card_bin, mcc_check, mcc_mismatch,` — точка, сумма, дата и время, BIN карты, MCC в чеке, флаг расхождения MCC.
- `case when status <> 'R' then 1 else 0 end as is_success,` — 1 для успешной операции, 0 для отказа. Среднее от этого поля — доля успешных.
- `unix_timestamp(date_t)` — дата-время операции в секундах от 1970 года. Так время можно вычитать.
- `- unix_timestamp(lag(date_t) over (partition by retl_id order by date_t, transaction_id)) as time_diff_sec` — минус время предыдущей операции этой же точки. `lag(date_t)` — значение `date_t` из предыдущей строки; `partition by retl_id` — предыдущая строка ищется только среди операций той же точки; `order by date_t, transaction_id` — операции упорядочены по времени, при одинаковом времени — по номеру. Результат — сколько секунд прошло с предыдущей операции точки. У первой операции точки предыдущей нет, поле пустое.
- `from sandbox_ai.tmp_shestopalov_pt_mart` — из витрины.
- `),` — конец подзапроса.

### Подзапрос `agg` — показатели операций точки

```sql
agg as (
  select
    retl_id,
    count(*) as tx_count,
    sum(sum_t) as turnover,
    avg(sum_t) as avg_amount,
    min(sum_t) as min_amount,
    max(sum_t) as max_amount,
    appx_median(sum_t) as median_amount,
    stddev_samp(sum_t) as std_amount,
    variance_samp(sum_t) as var_amount,
    avg(time_diff_sec) as avg_interval,
    appx_median(time_diff_sec) as median_interval,
    avg(is_success) as success_rate,
    count(distinct to_date(date_t)) as active_days,
    count(distinct card_bin) as unique_bins,
    avg(mcc_mismatch) as mcc_mismatch_share
  from trx
  group by retl_id
),
```

- `agg as (select retl_id,` — подзапрос `agg`, одна строка на точку.
- `count(*) as tx_count,` — число операций, включая отказы.
- `sum(sum_t) as turnover,` — сумма всех операций.
- `avg(sum_t) as avg_amount,` — средняя сумма операции.
- `min(sum_t) as min_amount,` — минимальная сумма. Часто 1 ₽: проверочные операции терминала или карты.
- `max(sum_t) as max_amount,` — максимальная сумма.
- `appx_median(sum_t) as median_amount,` — медиана: половина операций меньше этой суммы, половина больше. Меньше зависит от единичных крупных чеков, чем среднее. `appx_` — Impala считает медиану приближённо: точная медиана на десятках миллионов строк требует сортировки всех сумм, а приближённая отличается от неё незначительно.
- `stddev_samp(sum_t) as std_amount,` — стандартное отклонение сумм: насколько суммы разбросаны вокруг среднего. У магазина с одинаковыми чеками маленькое, у точки с чеками от 10 ₽ до 50 000 ₽ — большое.
- `variance_samp(sum_t) as var_amount,` — дисперсия: квадрат стандартного отклонения. Добавлена по запросу продукта.
- `avg(time_diff_sec) as avg_interval,` — средний интервал между операциями, в секундах. Пустое поле у первой операции точки в среднее не входит.
- `appx_median(time_diff_sec) as median_interval,` — медианный интервал: типичная пауза между покупками, без влияния ночных перерывов и выходных.
- `avg(is_success) as success_rate,` — доля успешных операций.
- `count(distinct to_date(date_t)) as active_days,` — в скольких разных днях были операции. `to_date` отбрасывает время, оставляя дату.
- `count(distinct card_bin) as unique_bins,` — сколько разных BIN карт: грубая оценка разнообразия покупателей и банков-эмитентов.
- `avg(mcc_mismatch) as mcc_mismatch_share` — доля операций, где MCC в чеке не равен текущему MCC точки.
- `from trx group by retl_id` — из подзапроса `trx`, одна строка на точку.

Все суммовые показатели считаются по всем операциям, включая отказы. Считать ли их только по успешным — вопрос к обсуждению с коллегами.

### Подзапрос `codes` — все MCC из чеков точки

```sql
codes as (
  select retl_id, group_concat(distinct cast(mcc_check as string), ',') as mcc_trx_codes
  from trx
  group by retl_id
),
```

- `select retl_id, group_concat(distinct cast(mcc_check as string), ',') as mcc_trx_codes` — все разные MCC из чеков точки через запятую, например `5411,5499`. `distinct` — каждый код один раз; `cast(... as string)` — склеивать можно только строки.
- `from trx group by retl_id` — одна строка на точку.

### Подзапрос `attr` — признаки точки и клиента

```sql
attr as (
  select
    o.retl_id,
    o.inn,
    coalesce(cast(o.mcc_period as string), 'не заполнен') as mcc_code,
    cast(o.mcc_outlet as string) as mcc_outlet,
    o.mcc_changed,
    coalesce(o.region_outlet, 'не заполнен') as region,
    case when o.region_outlet in ('04', '45') then o.region_outlet else 'прочие' end as region_group,
    c.region as region_client,
    coalesce(c.business_size, 'нет ЗО') as business_size,
    coalesce(c.okved, 'не заполнен') as okved,
    coalesce(substring(c.okved, 1, 2), 'не заполнен') as okved_class,
    coalesce(c.okopf, 'НЕИЗВЕСТНО') as okopf,
    c.date_acquiring
  from sandbox_ai.tmp_shestopalov_pt_outlet o
  left join sandbox_ai.tmp_shestopalov_pt_client c
    on c.inn = o.inn
)
```

- `attr as (select o.retl_id, o.inn,` — подзапрос `attr`: номер точки и ИНН из таблицы точек.
- `coalesce(cast(o.mcc_period as string), 'не заполнен') as mcc_code,` — MCC точки для групп — самый частый в успешных чеках. `cast(... as string)` — переводим в строку, чтобы ниже склеить с регионом. `coalesce(..., 'не заполнен')` — если у точки не было успешных операций и MCC пустой, пишем `не заполнен`: такие точки попадут в отдельную группу, а не пропадут.
- `cast(o.mcc_outlet as string) as mcc_outlet,` — текущий MCC из справочника, строкой.
- `o.mcc_changed,` — флаг смены MCC.
- `coalesce(o.region_outlet, 'не заполнен') as region,` — регион точки.
- `case when o.region_outlet in ('04', '45') then o.region_outlet else 'прочие' end as region_group,` — группа региона для сравнения: 04 Красноярский край и 45 Москва отдельно, остальные вместе — «прочие». В остальных регионах точек одного MCC слишком мало для отдельной группы.
- `c.region as region_client,` — регион регистрации клиента, для сравнения с регионом точки.
- `coalesce(c.business_size, 'нет ЗО') as business_size,` — размер бизнеса; пустой — `нет ЗО`.
- `coalesce(c.okved, 'не заполнен') as okved,` — ОКВЭД клиента.
- `coalesce(substring(c.okved, 1, 2), 'не заполнен') as okved_class,` — первые 2 цифры ОКВЭД: укрупнённый вид деятельности, например 47 — розничная торговля.
- `coalesce(c.okopf, 'НЕИЗВЕСТНО') as okopf,` — форма собственности.
- `c.date_acquiring` — дата первого договора эквайринга клиента.
- `from sandbox_ai.tmp_shestopalov_pt_outlet o left join sandbox_ai.tmp_shestopalov_pt_client c on c.inn = o.inn` — к точке присоединяем её клиента по ИНН; `left join` — точка остаётся, даже если клиента нет.

### Итоговая выборка

```sql
select
  t.retl_id,
  t.inn,
  a.tx_count,
  a.turnover,
  a.avg_amount,
  a.min_amount,
  a.max_amount,
  a.median_amount,
  a.std_amount,
  a.var_amount,
  a.avg_interval,
  a.median_interval,
  a.success_rate,
  a.active_days,
  a.unique_bins,
  a.mcc_mismatch_share,
  k.mcc_trx_codes,
  t.mcc_code,
  t.mcc_outlet,
  t.mcc_changed,
  t.region,
  t.region_group,
  t.region_client,
  t.business_size,
  t.okved,
  t.okved_class,
  t.okopf,
  t.date_acquiring,
  concat(t.mcc_code, ' | ', t.region_group) as slice_mcc_region,
  concat(t.mcc_code, ' | ', t.business_size) as slice_mcc_size
from agg a
join attr t
  on t.retl_id = a.retl_id
left join codes k
  on k.retl_id = a.retl_id
""")
```

- `t.retl_id, t.inn,` — точка и клиент.
- `a.tx_count ... a.mcc_mismatch_share,` — показатели операций из `agg`.
- `k.mcc_trx_codes,` — все MCC из чеков.
- `t.mcc_code ... t.date_acquiring,` — признаки точки и клиента из `attr`.
- `concat(t.mcc_code, ' | ', t.region_group) as slice_mcc_region,` — группа для сравнения «MCC + регион», например `5411 | прочие`. `concat` склеивает строки.
- `concat(t.mcc_code, ' | ', t.business_size) as slice_mcc_size` — группа «MCC + размер бизнеса», например `5814 | Мелкий`.
- `from agg a join attr t on t.retl_id = a.retl_id` — показатели и признаки соединяем по точке. `join`, а не `left join`: в профиль попадают точки, у которых есть и операции, и запись в таблице точек, — это все точки из операций.
- `left join codes k on k.retl_id = a.retl_id` — присоединяем список MCC.
- `""")` — конец текста запроса.

## Ячейка 4. Проверка

```python
import pandas as pd

pd.set_option("display.max_columns", None)
```

- `import pandas as pd` — подключаем pandas.
- `pd.set_option("display.max_columns", None)` — показывать все колонки, в профиле их 30.

```sql
select count(*) as outlets,
       count(distinct retl_id) as unique_outlets,
       sum(case when mcc_code = 'не заполнен' then 1 else 0 end) as no_mcc,
       sum(case when region = 'не заполнен' then 1 else 0 end) as no_region,
       sum(case when region <> region_client then 1 else 0 end) as region_differs,
       sum(mcc_changed) as mcc_changed
from sandbox_ai.tmp_shestopalov_pt_profile
```

- `count(*) as outlets, count(distinct retl_id) as unique_outlets,` — строк и разных точек, должны совпасть.
- `sum(case when mcc_code = 'не заполнен' ...) as no_mcc,` — точки без MCC: без единой успешной операции.
- `sum(case when region = 'не заполнен' ...) as no_region,` — точки без региона.
- `sum(case when region <> region_client ...) as region_differs,` — точки, у которых регион точки не равен региону регистрации клиента.
- `sum(mcc_changed) as mcc_changed` — точки, которым меняли MCC.

Результат запуска: 7482 точки, все уникальны. Без MCC — 163 (только отказы за период), без региона — 0, регион точки отличается от региона клиента у 529 (сети и клиенты, торгующие не там, где зарегистрированы), MCC меняли у 44.

```sql
select *
from sandbox_ai.tmp_shestopalov_pt_profile
limit 20
```

- `select * ... limit 20` — все поля профиля, первые 20 точек.

## Вопросы, которые могут задать

**Почему медиана приближённая?** Точная медиана требует отсортировать все суммы каждой точки. `appx_median` в Impala быстрее и на наших объёмах отличается от точной незначительно.

**Почему интервалы в секундах и что с ночными перерывами?** Секунды — результат вычитания дат через `unix_timestamp`. Средний интервал сильно растягивают ночи и выходные, поэтому рядом есть медианный: он показывает типичную паузу между покупками в рабочее время.

**Почему `min_amount` часто 1 ₽?** Минимум считается по всем операциям, включая отказы и проверочные операции терминала. Если нужен минимальный реальный чек, считать надо по успешным операциям.

**Почему группа региона только 04, 45 и «прочие»?** Чтобы группы были достаточно большими для сравнения. В отдельном регионе точек одного MCC часто единицы — норму по ним не построить.

**Почему `var_amount`, если есть `std_amount`?** Дисперсия — квадрат стандартного отклонения, новой информации не несёт. Добавлена по запросу продукта.
