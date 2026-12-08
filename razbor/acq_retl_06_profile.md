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
- `avg(mcc_mismatch) as mcc_mismatch_share,` — доля операций, где MCC в чеке не равен текущему MCC точки.
- `stddev_samp(case when is_success = 1 then sum_t end) / avg(case when is_success = 1 then sum_t end) as cv_amount` — коэффициент вариации чеков: стандартное отклонение, делённое на средний чек, только по успешным операциям. `case when is_success = 1 then sum_t end` оставляет сумму успешной операции, а у отказа даёт пусто — пустые значения в расчёт не входят. Деление на средний убирает масштаб: у кофейни и автосалона разброс в рублях несравним, а в долях от среднего чека — сравним. 0,1 — чеки почти одинаковые, 1 — разброс равен среднему чеку, 3 — очень разные чеки. В проверках `07` поле не участвует: ровные чеки бывают и у честных точек (пельменная с одним меню), — это показатель профиля для просмотра глазами.
- `from trx group by retl_id` — из подзапроса `trx`, одна строка на точку.

Остальные суммовые показатели считаются по всем операциям, включая отказы. Считать ли их только по успешным — вопрос к обсуждению с коллегами.

### Подзапрос `monthly` — оборот точки по месяцам

```sql
monthly as (
  select retl_id, substr(cast(date_t as string), 1, 7) as month, sum(sum_t) as turnover
  from sandbox_ai.tmp_shestopalov_pt_mart
  where status <> 'R'
  group by retl_id, substr(cast(date_t as string), 1, 7)
),
```

- `select retl_id, substr(cast(date_t as string), 1, 7) as month, sum(sum_t) as turnover` — точка, месяц (`2026-03`) и оборот за этот месяц.
- `from sandbox_ai.tmp_shestopalov_pt_mart where status <> 'R'` — из витрины, только успешные операции: отказы не приносят оборота.
- `group by retl_id, substr(...)` — одна строка на точку и месяц. Месяцы, где у точки не было успешных операций, в таблицу не попадают.

### Подзапрос `size_calc` — типичный месяц и разброс по месяцам

```sql
size_calc as (
  select
    retl_id,
    appx_median(turnover) as median_month_turnover,
    count(*) as active_months,
    stddev_samp(turnover) / avg(turnover) as cv_month
  from monthly
  group by retl_id
),
```

- `appx_median(turnover) as median_month_turnover` — медианный месячный оборот: типичный месяц точки. Медиана, а не среднее: один аномальный месяц её не сдвигает. По месяцам работы, а не за год: точка, открытая в августе, не выглядит меньше такой же точки, работавшей весь год.
- `count(*) as active_months` — сколько месяцев у точки были успешные операции.
- `stddev_samp(turnover) / avg(turnover) as cv_month` — коэффициент вариации месячного оборота: насколько месяцы отличаются друг от друга. Ровная работа — 0,1–0,3; точка, которая полгода работала по 200 тыс., а потом сделала месяц на 5 млн, — больше 1. При одном месяце работы поле пустое.
- `from monthly group by retl_id` — одна строка на точку.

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

### Подзапросы `zo_share`, `bank_share`, `size_rank`, `sized` — размер точки

У точки два размера. `business_size` — ЗО клиента словами (ДМ = Мелкий, ДМСБ = Средний, ДКБ = Крупный, остальное — нет ЗО), одинаковая у всех точек клиента: у сети ДКБ все точки «Крупный», даже если одна точка делает 90% оборота, а остальные маленькие. `outlet_size` — расчётный размер по обороту самой точки. Он считается так, чтобы внутри каждого MCC доли Микро / Малый + Средний / ДКБ совпали с долями ЗО Мелкий / Средний / Крупный среди точек этого MCC.

```sql
zo_share as (
  select
    t.mcc_code,
    sum(case when t.business_size = 'Мелкий' then 1 else 0 end) / count(*) as p_micro,
    sum(case when t.business_size = 'Средний' then 1 else 0 end) / count(*) as p_mid
  from attr t
  join size_calc s
    on s.retl_id = t.retl_id
  where t.business_size in ('Мелкий', 'Средний', 'Крупный')
  group by t.mcc_code
),
```

- `zo_share` — доли ЗО внутри каждого MCC. Берём точки с оборотом (`join size_calc`) и известной ЗО (`where ... in (...)`), «нет ЗО» в долях не участвует.
- `sum(case when t.business_size = 'Мелкий' then 1 else 0 end) / count(*) as p_micro` — доля точек клиентов с ЗО «Мелкий»: сколько таких точек, делённое на все точки MCC с известной ЗО. Например, 60 из 100 — 0,6.
- `p_mid` — то же для «Средний». Доля «Крупный» отдельно не нужна: это всё, что осталось.
- `bank_share` — те же доли по всему банку, без `group by`. Запасной вариант для MCC, где ни у одной точки нет ЗО.

```sql
size_rank as (
  select
    t.retl_id,
    t.mcc_code,
    row_number() over (partition by t.mcc_code order by s.median_month_turnover, t.retl_id) as rn,
    count(*) over (partition by t.mcc_code) as n
  from attr t
  join size_calc s
    on s.retl_id = t.retl_id
),
```

- `row_number() over (partition by t.mcc_code order by s.median_month_turnover, t.retl_id) as rn` — место точки внутри своего MCC по медианному месяцу от меньшего к большему: самая маленькая получает 1. `t.retl_id` в сортировке — чтобы при одинаковом обороте порядок не менялся от запуска к запуску.
- `count(*) over (partition by t.mcc_code) as n` — сколько точек с оборотом в MCC.

```sql
sized as (
  select
    r.retl_id,
    case
      when r.rn <= round(r.n * coalesce(z.p_micro, b.p_micro)) then 'Микро'
      when r.rn <= round(r.n * (coalesce(z.p_micro, b.p_micro) + coalesce(z.p_mid, b.p_mid))) then 'Малый + Средний'
      else 'ДКБ'
    end as outlet_size
  from size_rank r
  cross join bank_share b
  left join zo_share z
    on z.mcc_code = r.mcc_code
)
```

- `r.rn <= round(r.n * p_micro)` — точка в нижних `p_micro` долях своего MCC — Микро. Пример: в MCC 100 точек, доля Мелких 0,6 — места 1–60 Микро.
- `r.rn <= round(r.n * (p_micro + p_mid))` — следующие `p_mid` — Малый + Средний: при доле Средних 0,3 — места 61–90.
- `else 'ДКБ'` — остальные, самые крупные: места 91–100.
- `coalesce(z.p_micro, b.p_micro)` — доля по MCC, а если в MCC нет точек с ЗО — по банку.
- `cross join bank_share b` — у `bank_share` одна строка, она приклеивается к каждой точке.
- `left join zo_share z on z.mcc_code = r.mcc_code` — доли своего MCC; `left` — точка остаётся, даже если долей по MCC нет.

Пример: в MCC 1234 10 точек. По ЗО их клиентов 6 Мелкий, 3 Средний, 1 Крупный. Точки выстраиваем по медианному месяцу: 6 самых маленьких — Микро, следующие 3 — Малый + Средний, самая крупная — ДКБ. Точка сети ДКБ с маленьким оборотом получит `business_size = Крупный`, но `outlet_size = Микро`.

Почему внутри MCC: у автосалона «мелкий» месяц больше, чем у кофейни «крупный». Сравнивать размер имеет смысл только среди точек того же вида деятельности. Почему по долям ЗО: так расчётный размер сохраняет привычную для банка структуру — сколько в MCC мелкого, среднего и крупного бизнеса, — но каждую точку относит к классу по её собственному обороту.

Следствие: крупных клиентов мало, поэтому группы «MCC | ДКБ» маленькие. Если в группе меньше 30 точек, в разрезе «MCC + размер» она не проверяется — её точки проверяются в разрезах MCC и MCC + регион.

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
  a.cv_amount,
  s.median_month_turnover,
  s.active_months,
  s.cv_month,
  coalesce(z.outlet_size, 'нет оборота') as outlet_size,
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
  concat(t.mcc_code, ' | ', coalesce(z.outlet_size, 'нет оборота')) as slice_mcc_size
from agg a
join attr t
  on t.retl_id = a.retl_id
left join codes k
  on k.retl_id = a.retl_id
left join size_calc s
  on s.retl_id = a.retl_id
left join sized z
  on z.retl_id = a.retl_id
""")
```

- `t.retl_id, t.inn,` — точка и клиент.
- `a.tx_count ... a.cv_amount,` — показатели операций из `agg`.
- `s.median_month_turnover, s.active_months, s.cv_month,` — типичный месяц, число месяцев работы и разброс по месяцам из `size_calc`.
- `coalesce(z.outlet_size, 'нет оборота') as outlet_size,` — размер точки; у точек без успешных операций — `нет оборота`.
- `k.mcc_trx_codes,` — все MCC из чеков.
- `t.mcc_code ... t.date_acquiring,` — признаки точки и клиента из `attr`.
- `concat(t.mcc_code, ' | ', t.region_group) as slice_mcc_region,` — группа для сравнения «MCC + регион», например `5411 | прочие`. `concat` склеивает строки.
- `concat(t.mcc_code, ' | ', coalesce(z.outlet_size, 'нет оборота')) as slice_mcc_size` — группа «MCC + размер точки», например `5814 | Микро`.
- `from agg a join attr t on t.retl_id = a.retl_id` — показатели и признаки соединяем по точке. `join`, а не `left join`: в профиль попадают точки, у которых есть и операции, и запись в таблице точек, — это все точки из операций.
- `left join codes k ...`, `left join size_calc s ...`, `left join sized z ...` — присоединяем список MCC, месячные показатели и размер. `left join` — точка без успешных операций остаётся в профиле с пустыми месячными полями.
- `""")` — конец текста запроса.

## Ячейка 4. Проверка

```python
import pandas as pd

pd.set_option("display.max_columns", None)
```

- `import pandas as pd` — подключаем pandas.
- `pd.set_option("display.max_columns", None)` — показывать все колонки, в профиле их 35.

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

Результат запуска на годе: 10 368 точек, все уникальны. Без MCC — 444 (только отказы за период), без региона — 0, регион точки отличается от региона клиента у 765 (сети и клиенты, торгующие не там, где зарегистрированы), MCC меняли у 47.

Размер точки по долям ЗО: Микро 7317 (73,7%, типичный медианный месяц 148 тыс. ₽), Малый + Средний 2001 (20,2%, 1,02 млн ₽), ДКБ 606 (6,1%, 3,11 млн ₽), нет оборота 444 — те же точки, что без MCC. Доли совпали с долями ЗО точек (ДМ 73,7%, ДМСБ 20,2%, ДКБ 6,1%) и внутри MCC — до округления. ЗО × размер: по диагонали 6805 точек (69%); 164 точки клиентов ДКБ — Микро, 196 точек клиентов ДМ — ДКБ. Групп «MCC + размер» от 30 точек — 47 (35 Микро, 9 Малый + Средний, 3 ДКБ). Для сравнения, при прежнем правиле (трети) было: Микро 3370, Малый + Средний 3301, ДКБ 3253.

```sql
select outlet_size,
       count(*) as outlets,
       min(median_month_turnover) as min_month_turnover,
       appx_median(median_month_turnover) as median_month_turnover,
       max(median_month_turnover) as max_month_turnover
from sandbox_ai.tmp_shestopalov_pt_profile
group by outlet_size
order by median_month_turnover
```

- `select outlet_size, count(*) as outlets,` — сколько точек в каждом размере.
- `min(...)`, `appx_median(...)`, `max(...)` — наименьший, медианный и наибольший типичный месяц в каждом размере.
- `group by outlet_size order by median_month_turnover` — строка на размер, от меньших к большим.

Как читать: доли Микро, Малый + Средний и ДКБ должны быть близки к долям ЗО Мелкий, Средний, Крупный; `нет оборота` — точки без успешных операций. Границы размеров пересекаются (максимум Микро больше минимума ДКБ) — это нормально: размеры считаются внутри каждого MCC, и у дорогого MCC микро-точка крупнее, чем у дешёвого.

Дальше две таблицы. Первая — `business_size` × `outlet_size` по точкам: сколько точек клиентов каждой ЗО получили каждый расчётный размер. По диагонали — совпадения; вне диагонали — точки, у которых оборот не соответствует ЗО клиента (например, маленькая точка крупной сети). Вторая — доли ЗО и доли расчётных размеров по 10 крупнейшим MCC: они должны почти совпадать, расхождение — только из-за округления и точек «нет ЗО».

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

**Как используется дисперсия?** Через производные от неё. `cv_month` — коэффициент вариации месячного оборота (стандартное отклонение, делённое на среднее): в `07` сравнивается с медианой группы и показывает точки с всплесками. Стандартное отклонение прошлых месяцев точки — в `07` основа z-оценки «точка против своей истории». `cv_amount` (разброс чеков) остаётся в профиле, но в проверках не участвует.

**Почему размер точки — по долям ЗО внутри MCC, а не пороги в рублях?** Единые пороги делают почти все кофейни «Микро», а почти все автосалоны «ДКБ» — тогда разрез «MCC + размер» ничего не добавляет к MCC. Доли ЗО внутри MCC сохраняют банковскую структуру мелкого, среднего и крупного бизнеса, а класс точке дают по её собственному обороту.

**Зачем два размера — `business_size` и `outlet_size`?** ЗО — признак клиента, одинаковый у всех его точек. Расчётный размер — признак точки. Сравнение двух показывает, например, маленькие точки крупных клиентов. Третье похожее поле, `slice_mcc_size`, — не размер, а название группы сравнения в разрезе «MCC + размер»: MCC и `outlet_size` через вертикальную черту. В выгрузках `07` ЗО показывается банковскими названиями в столбце `зо_клиента`.

**Почему размер по типичному месяцу, а не за год или помесячно?** Тестам нужна одна группа на весь период, поэтому размер один. Сумма за год занижает размер недавно открытых точек, поэтому берётся медиана по месяцам работы.
