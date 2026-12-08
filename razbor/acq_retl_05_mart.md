# 5. acq_retl_05_mart — витрина

Общие обозначения (`with imp`, `execute`, `fetch`, псевдонимы таблиц, `join`) — в файле `acq_retl_00_general`.

## Зачем

Собирает итоговую витрину `sandbox_ai.tmp_shestopalov_pt_mart`: одна строка — одна операция, к которой подписаны атрибуты точки, клиента и терминала. На этой таблице строится профиль точек в `acq_retl_06_profile`. Своих расчётов в тетрадке почти нет: соединение четырёх таблиц и флаг `mcc_mismatch`.

## Ячейка 3. Сборка витрины

```python
with imp:
    imp.execute("drop table if exists sandbox_ai.tmp_shestopalov_pt_mart")
    imp.execute("""
create table sandbox_ai.tmp_shestopalov_pt_mart as
select
```

- `with imp:` — открываем соединение.
- `imp.execute("drop table if exists ...")` — удаляем прошлую версию витрины.
- `create table sandbox_ai.tmp_shestopalov_pt_mart as` — создаём витрину из результата запроса.
- `select` — дальше список полей. Буква перед точкой показывает, из какой таблицы поле: `f` — операции, `o` — точка, `c` — клиент, `t` — терминал.

### Поля операции

```sql
  f.inn,
  f.retl_id,
  f.id_pos_terminal,
  f.n_agr,
  f.transaction_id,
  f.date_t,
  f.sum_t,
  f.status,
  f.mcc_check,
```

- `f.inn, f.retl_id, f.id_pos_terminal, f.n_agr,` — ИНН клиента, номер точки, номер терминала, номер договора.
- `f.transaction_id, f.date_t, f.sum_t, f.status, f.mcc_check,` — номер операции, дата и время, сумма, статус (`R` — отказ), MCC из чека. Все — из `acq_retl_01_trx`.

### Поля точки и флаг расхождения MCC

```sql
  o.mcc_period,
  o.mcc_outlet,
  case when f.mcc_check <> o.mcc_outlet then 1 else 0 end as mcc_mismatch,
  f.card_bin,
  f.mrc_city,
  o.outlet_name,
  o.outlet_address,
  o.mcc_profile,
  o.owner_inn,
  o.owner_match,
  o.mcc_changed,
  o.region_outlet,
```

- `o.mcc_period,` — MCC точки за период, самый частый в чеках. По нему точка попадает в группу.
- `o.mcc_outlet,` — текущий MCC точки в справочнике.
- `case when f.mcc_check <> o.mcc_outlet then 1 else 0 end as mcc_mismatch,` — 1, если MCC в чеке этой операции не равен текущему MCC точки. Например, у сети, которую перекодировали 12 августа, все операции с 1 по 12 августа получат `mcc_mismatch = 1`.
- `f.card_bin, f.mrc_city,` — BIN карты и город точки из операции.
- `o.outlet_name, o.outlet_address, o.mcc_profile,` — название, адрес и профиль точки.
- `o.owner_inn, o.owner_match,` — ИНН владельца точки по справочнику и признак совпадения с клиентом договора.
- `o.mcc_changed,` — точке меняли MCC.
- `o.region_outlet,` — регион точки.

### Поля клиента

```sql
  c.okved,
  c.okopf,
  c.region,
  c.filial,
  c.ogrn,
  c.jur_address,
  c.ssp_ocrm,
  c.business_size,
  c.date_acquiring,
  c.date_agr_current,
```

- `c.okved, c.okopf, c.region, c.filial, c.ogrn, c.jur_address,` — ОКВЭД, форма, регион регистрации клиента, филиал, ОГРН, юридический адрес.
- `c.ssp_ocrm, c.business_size,` — зона ответственности и размер бизнеса.
- `c.date_acquiring, c.date_agr_current,` — дата первого договора эквайринга и самая ранняя дата договоров из операций. Все — из `acq_retl_03_client`.

### Поля терминала

```sql
  t.version,
  t.date_on,
  t.date_off
```

- `t.version, t.date_on, t.date_off` — модель устройства, даты установки и снятия терминала из `acq_retl_04_terminal`. После последнего поля запятой нет.

### Соединение таблиц

```sql
from sandbox_ai.tmp_shestopalov_pt_trx f
left join sandbox_ai.tmp_shestopalov_pt_outlet o
  on o.retl_id = f.retl_id
left join sandbox_ai.tmp_shestopalov_pt_client c
  on c.inn = f.inn
left join sandbox_ai.tmp_shestopalov_pt_terminal t
  on t.id_pos_terminal = f.id_pos_terminal
""")
```

- `from sandbox_ai.tmp_shestopalov_pt_trx f` — основа — таблица операций, псевдоним `f`.
- `left join sandbox_ai.tmp_shestopalov_pt_outlet o on o.retl_id = f.retl_id` — присоединяем точку по номеру точки.
- `left join sandbox_ai.tmp_shestopalov_pt_client c on c.inn = f.inn` — присоединяем клиента по ИНН.
- `left join sandbox_ai.tmp_shestopalov_pt_terminal t on t.id_pos_terminal = f.id_pos_terminal` — присоединяем терминал по номеру терминала.
- Все соединения `left join`: операция остаётся в витрине, даже если для неё не нашлась точка, клиент или терминал, — тогда соответствующие поля пустые. В каждой присоединяемой таблице одна строка на ключ, поэтому операции не размножаются.
- `""")` — конец текста запроса.

## Ячейка 4. Проверка

```python
import pandas as pd

pd.set_option("display.max_columns", None)
```

- `import pandas as pd` — подключаем pandas.
- `pd.set_option("display.max_columns", None)` — показывать все колонки таблицы. В витрине их больше 30, а по умолчанию pandas прячет середину за `...`.

```sql
select f.fact_rows, m.mart_rows
from (select count(*) as fact_rows from sandbox_ai.tmp_shestopalov_pt_trx) f
cross join (select count(*) as mart_rows from sandbox_ai.tmp_shestopalov_pt_mart) m
```

- `select f.fact_rows, m.mart_rows` — два числа рядом: строк в таблице операций и строк в витрине.
- `from (select count(*) as fact_rows from sandbox_ai.tmp_shestopalov_pt_trx) f` — вложенный запрос: число строк в операциях, псевдоним `f`.
- `cross join (select count(*) as mart_rows from sandbox_ai.tmp_shestopalov_pt_mart) m` — второй вложенный запрос: число строк в витрине. `cross join` ставит строки рядом без условия; у каждого запроса одна строка, поэтому в результате тоже одна.

Как читать результат: числа должны совпасть. Меньше — операции потерялись, больше — какое-то соединение размножило строки. Результат запуска на годе: 85 318 531 и 85 318 531 — совпадает.

```sql
select substr(cast(date_t as string), 1, 7) as month,
       count(*) as trx_cnt,
       count(distinct retl_id) as outlets,
       sum(sum_t) as turnover,
       avg(case when status <> 'R' then 1 else 0 end) as success_share,
       avg(mcc_mismatch) as mcc_mismatch_share
from sandbox_ai.tmp_shestopalov_pt_mart
group by 1
order by 1
```

- `substr(cast(date_t as string), 1, 7) as month,` — год и месяц операции, например `2026-08`.
- `count(*) as trx_cnt,` — операций в месяце.
- `count(distinct retl_id) as outlets,` — сколько точек работало в месяце.
- `sum(sum_t) as turnover,` — сумма операций, включая отказы.
- `avg(case when status <> 'R' then 1 else 0 end) as success_share,` — доля успешных операций: среднее от единиц (успех) и нулей (отказ).
- `avg(mcc_mismatch) as mcc_mismatch_share` — доля операций, у которых MCC в чеке не равен текущему MCC точки.
- `group by 1 order by 1` — по месяцам, по порядку.

Чего ждать: число операций и точек по месяцам близкое; `mcc_mismatch_share` выше в августе — в нём операции сети до смены кода 12 августа.

```sql
select *
from sandbox_ai.tmp_shestopalov_pt_mart
limit 20
```

- `select * ... limit 20` — все поля витрины, первые 20 строк: как выглядит операция со всеми атрибутами.

## Вопросы, которые могут задать

**Зачем отдельная витрина, если всё есть в четырёх таблицах?** Чтобы профиль и анализ читали одну таблицу и не повторяли соединения в каждом запросе.

**Почему `mcc_mismatch` сравнивает с текущим MCC, а не с `mcc_period`?** Флаг показывает, что код в чеке отличается от того, что сейчас записано у точки в справочнике. У точек, которым меняли MCC, такие операции ожидаемы — это след смены кода. Поэтому рядом лежит `mcc_changed`: расхождения у точки с `mcc_changed = 1` сами по себе не подозрительны.
