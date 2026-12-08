# Витрина ТЭ по торговым точкам: объяснение кода тетрадок

Документ для показа кода коллегам. По каждой тетрадке: зачем она нужна и что делает каждая строка кода. Ячейка подключения к Impala одинаковая во всех тетрадках и построчно не разбирается.

Тетрадки запускаются по порядку:

1. `acq_retl_01_trx` — операции.
2. `acq_retl_02_outlet` — торговые точки.
3. `acq_retl_03_client` — клиенты.
4. `acq_retl_04_terminal` — терминалы.
5. `acq_retl_05_mart` — витрина: операция + точка + клиент + терминал.
6. `acq_retl_06_profile` — профиль точки: показатели операций и группы для сравнения.
7. `acq_retl_07_outlet_tests` — точка против своей группы: проверки и список подозрительных точек в Excel.

Вторую, третью и четвёртую можно запускать в любом порядке: каждой нужна только первая.

## Общее

**Подключение.** Вторая ячейка каждой тетрадки создаёт подключение к Impala и кладёт его в переменную `imp`: схема по умолчанию `sandbox_ai`, очередь `ai`, вход через Kerberos от имени пользователя.

**Три команды, через которые идут запросы:**

- `with imp:` — открыть соединение на время блока; после блока оно закрывается само.
- `imp.execute("...")` — выполнить запрос, который ничего не возвращает: создать таблицу, удалить, вставить строки, задать настройку.
- `imp.fetch("...")` — выполнить запрос и вернуть результат таблицей в тетрадку.

**Как читать SQL-запросы:**

- `with имя as (...)` — подготовительный подзапрос с именем. Дальше в запросе к нему обращаются как к таблице. Их может быть несколько через запятую.
- После имени таблицы стоит короткий псевдоним: `ods_alpha.scd1_trx t` — дальше эта таблица называется `t`, а её поле `n_trx` пишется `t.n_trx`.
- `join` — присоединить строки другой таблицы по условию после `on`; строки, для которых пары не нашлось, отбрасываются. `left join` — то же, но строки левой таблицы остаются, даже если пары нет.
- Даты в ODS хранятся строкой вида `2026-08-01 10:15:00`. Их можно сравнивать со строкой `'2026-08-01'`: порядок строк совпадает с порядком дат.

## 1. acq_retl_01_trx — операции

### Зачем

Собирает таблицу операций `sandbox_ai.tmp_shestopalov_pt_trx`: одна строка — одна покупка по торговому эквайрингу РСХБ за год, с ноября 2025 по октябрь 2026. К каждой операции подписан ИНН клиента по её договору эквайринга. На этой таблице строятся все следующие тетрадки.

Цепочка: операция (`scd1_trx`) → договор операции (`scd1_trx_acq`) → договор (`scd1_agreements`) → клиент (`scd1_companies`, ИНН).

### Ячейка 3. Параметры

```python
FACT = "sandbox_ai.tmp_shestopalov_pt_trx"
```

- `FACT = "..."` — имя итоговой таблицы: схема `sandbox_ai`, таблица `tmp_shestopalov_pt_trx`. Записано один раз в переменную, дальше в коде используется `FACT`.

```python
REBUILD = False
```

- `REBUILD = False` — переключатель. `False` — уже загруженные месяцы остаются в таблице, дописываются только недостающие. `True` — таблица удаляется и все месяцы собираются заново.

```python
MONTHS = [
    ("2025-11-01", "2025-12-01"),
    ("2025-12-01", "2026-01-01"),
    ...
    ("2026-10-01", "2026-11-01"),
]
```

- `MONTHS = [` — начинаем список месяцев, которые нужно собрать: 12 месяцев с ноября 2025 по октябрь 2026.
- `("2025-11-01", "2025-12-01"),` — ноябрь 2025: первая дата — первый день месяца, вторая — первый день следующего месяца. В запросе возьмём операции `>= 2025-11-01` и `< 2025-12-01`, то есть ровно ноябрь, включая последний день до 23:59:59.
- Остальные строки — так же для каждого следующего месяца, последняя — октябрь 2026.
- `]` — конец списка.

Чтобы собрать другой период, достаточно поменять этот список: добавить или убрать пары дат. Уже загруженные месяцы при `REBUILD = False` повторно не считаются.
### Ячейка 3. Подготовительная часть запроса

```python
TRX_WITH = """
```

- `TRX_WITH = """` — начинаем текст запроса и кладём его в переменную `TRX_WITH`. Три кавычки позволяют писать текст в несколько строк. Это подготовительная часть запроса — подзапросы `agr`, `trx`, `trx_agr`. В тексте стоят метки `{d_first}` и `{d_next}`: перед запуском Python подставит на их место даты месяца.

#### Подзапрос `agr` — договоры, по которым берём операции

```sql
with agr as (
  select a.n_agr, c.c_inn as inn
  from ods_alpha.scd1_agreements a
  join ods_alpha.scd1_companies c
    on c.n_cmp = a.n_cmp_client
  where a.acq_class = 'SA'
    and coalesce(a.ods_deleted_flg, '0') <> '1'
    and coalesce(c.ods_deleted_flg, '0') <> '1'
    and a.d_valid_from < '{d_next}'
    and (a.d_valid_to is null or a.d_valid_to >= '{d_first}')
    and a.n_agr in (
      select t.n_agr
      from ods_alpha.scd1_agr_terms t
      where t.cf_ter_type = 'P'
        and coalesce(t.ods_deleted_flg, '0') <> '1'
        and t.d_valid_from < '{d_next}'
        and (t.d_valid_to is null or t.d_valid_to >= '{d_first}')
    )
),
```

- `with agr as (` — начинаем подзапрос `agr`: список договоров, по которым берём операции.
- `select a.n_agr, c.c_inn as inn` — берём номер договора `n_agr` и ИНН клиента `c_inn`, ИНН называем `inn`.
- `from ods_alpha.scd1_agreements a` — из таблицы договоров эквайринга, псевдоним `a`.
- `join ods_alpha.scd1_companies c` — присоединяем справочник компаний, псевдоним `c`.
- `on c.n_cmp = a.n_cmp_client` — по номеру карточки клиента: в договоре он в поле `n_cmp_client`, в справочнике компаний — `n_cmp`. Договор без карточки клиента отпадёт: без ИНН операцию некуда отнести.
- `where a.acq_class = 'SA'` — условия отбора. Первое: класс договора `SA`, торговый эквайринг.
- `and coalesce(a.ods_deleted_flg, '0') <> '1'` — договор не удалён в источнике. У каждой записи ODS есть флаг удаления, `1` — удалена. `coalesce(..., '0')` заменяет пустой флаг на `0`: пустой флаг тоже значит «не удалена». Без этого строки с пустым флагом отбросились бы, потому что сравнение пустого значения в SQL не даёт «истину».
- `and coalesce(c.ods_deleted_flg, '0') <> '1'` — карточка клиента тоже не удалена.
- `and a.d_valid_from < '{d_next}'` — договор начал действовать раньше первого дня следующего месяца, то есть до конца нашего месяца.
- `and (a.d_valid_to is null or a.d_valid_to >= '{d_first}')` — и не закончился до начала месяца: дата окончания пустая (бессрочный договор) или не раньше первого дня месяца. Вместе с предыдущей строкой: договор действовал хотя бы один день месяца.
- `and a.n_agr in (` — и номер договора есть в списке, который выдаёт вложенный запрос ниже.
- `select t.n_agr` — вложенный запрос выдаёт номера договоров...
- `from ods_alpha.scd1_agr_terms t` — ...из таблицы условий (тарифов) договоров, псевдоним `t`...
- `where t.cf_ter_type = 'P'` — ...у которых тип условия `P` — POS-терминал.
- `and coalesce(t.ods_deleted_flg, '0') <> '1'` — условие не удалено.
- `and t.d_valid_from < '{d_next}'` — условие начало действовать до конца месяца.
- `and (t.d_valid_to is null or t.d_valid_to >= '{d_first}')` — и не закончилось до начала месяца.
- `)` — конец вложенного запроса.
- `),` — конец подзапроса `agr`; запятая — дальше следующий подзапрос.

#### Подзапрос `trx` — операции месяца

```sql
trx as (
  select
    t.n_trx, t.c_nmrc, t.c_nter, t.d_trx_orig, t.n_amt_src, t.cf_trx_stat, t.n_mcc, t.n_bin, t.c_mrc_city,
    row_number() over (partition by t.n_trx order by t.ods_commit_ts desc) as rn
  from ods_alpha.scd1_trx t
  where t.d_trx_orig >= '{d_first}'
    and t.d_trx_orig < '{d_next}'
    and t.c_trx_class = 'SA'
    and t.c_trx_type = 'S01'
    and t.c_nter is not null
    and coalesce(t.ods_deleted_flg, '0') <> '1'
    and t.c_fiid_acq in (
      select f.c_fiid
      from ods_alpha.scd1_base24_fiids f
      where f.c_fiid_grp = 'RSHB'
    )
),
```

- `trx as (` — подзапрос `trx`: операции месяца.
- `select` — берём поля:
- `t.n_trx, t.c_nmrc, t.c_nter, t.d_trx_orig, t.n_amt_src, t.cf_trx_stat, t.n_mcc, t.n_bin, t.c_mrc_city,` — номер операции, номер торговой точки, номер терминала, дата и время операции, сумма, статус (`R` — отказ), MCC в чеке, BIN карты покупателя (первые цифры номера карты, по ним виден банк-эмитент), город точки из операции.
- `row_number() over (partition by t.n_trx order by t.ods_commit_ts desc) as rn` — одна операция может лежать в таблице несколькими строками: её загружали в хранилище несколько раз. `row_number()` нумерует строки: `partition by t.n_trx` — нумерация отдельно для каждого номера операции, `order by t.ods_commit_ts desc` — от самой свежей загрузки к старой. Номер кладём в поле `rn`. Ниже возьмём `rn = 1` — самую свежую версию операции.
- `from ods_alpha.scd1_trx t` — из таблицы операций эквайринга, псевдоним `t`.
- `where t.d_trx_orig >= '{d_first}'` — дата операции не раньше первого дня месяца...
- `and t.d_trx_orig < '{d_next}'` — ...и раньше первого дня следующего месяца.
- `and t.c_trx_class = 'SA'` — класс операции — торговый эквайринг.
- `and t.c_trx_type = 'S01'` — тип операции — покупка. Возвраты, отмены и прочие типы не берём.
- `and t.c_nter is not null` — у операции указан терминал.
- `and coalesce(t.ods_deleted_flg, '0') <> '1'` — запись не удалена.
- `and t.c_fiid_acq in (` — код эквайера операции есть в списке из вложенного запроса:
- `select f.c_fiid` — коды участников...
- `from ods_alpha.scd1_base24_fiids f` — ...из справочника участников процессинга Base24...
- `where f.c_fiid_grp = 'RSHB'` — ...которые входят в группу `RSHB`. Так оставляем операции, прошедшие через эквайринг РСХБ.
- `)` — конец вложенного запроса.
- `),` — конец подзапроса `trx`.

#### Подзапрос `trx_agr` — договор каждой операции

```sql
trx_agr as (
  select ta.n_trx, min(ta.n_agr) as n_agr
  from ods_alpha.scd1_trx_acq ta
  join agr
    on agr.n_agr = ta.n_agr
  where ta.n_trx in (select n_trx from trx)
  group by ta.n_trx
)
"""
```

- `trx_agr as (` — подзапрос `trx_agr`: какой договор у каждой операции.
- `select ta.n_trx, min(ta.n_agr) as n_agr` — номер операции и наименьший из её подходящих договоров.
- `from ods_alpha.scd1_trx_acq ta` — из таблицы связи «операция → договор эквайринга», псевдоним `ta`.
- `join agr` — присоединяем подзапрос `agr`...
- `on agr.n_agr = ta.n_agr` — ...по номеру договора. Остаются только договоры, прошедшие условия `agr`.
- `where ta.n_trx in (select n_trx from trx)` — только операции нашего месяца из `trx`, чтобы не читать связь за все годы.
- `group by ta.n_trx` — одна строка на операцию. Если подходящих договоров несколько, `min` выбирает договор с наименьшим номером. Проверка `09_lineage_checks` показала, что договор у операции всегда один; `min` — страховка, чтобы строки операции не размножились.
- `)` — конец подзапроса `trx_agr`.
- `"""` — конец текста `TRX_WITH`.

### Ячейка 3. Итоговая выборка

```python
TRX_SELECT = """
select
  agr.inn,
  t.c_nmrc as retl_id,
  t.c_nter as id_pos_terminal,
  ta.n_agr,
  t.n_trx as transaction_id,
  cast(t.d_trx_orig as timestamp) as date_t,
  t.n_amt_src as sum_t,
  t.cf_trx_stat as status,
  t.n_mcc as mcc_check,
  t.n_bin as card_bin,
  t.c_mrc_city as mrc_city
from trx t
join trx_agr ta
  on ta.n_trx = t.n_trx
join agr
  on agr.n_agr = ta.n_agr
where t.rn = 1
"""
```

- `TRX_SELECT = """` — вторая часть запроса, итоговая выборка, в переменную `TRX_SELECT`.
- `select` — поля итоговой таблицы:
- `agr.inn,` — ИНН клиента договора.
- `t.c_nmrc as retl_id,` — номер торговой точки, в витрине называется `retl_id`.
- `t.c_nter as id_pos_terminal,` — номер терминала.
- `ta.n_agr,` — номер договора эквайринга.
- `t.n_trx as transaction_id,` — номер операции.
- `cast(t.d_trx_orig as timestamp) as date_t,` — дата и время операции. В источнике это строка; `cast(... as timestamp)` превращает её в настоящую дату-время, чтобы дальше брать из неё час, день недели и месяц.
- `t.n_amt_src as sum_t,` — сумма операции.
- `t.cf_trx_stat as status,` — статус операции, `R` — отказ.
- `t.n_mcc as mcc_check,` — MCC из чека: код, который процессинг записал в операцию.
- `t.n_bin as card_bin,` — BIN карты.
- `t.c_mrc_city as mrc_city` — город точки из операции.
- `from trx t` — берём операции из подзапроса `trx`, псевдоним `t`.
- `join trx_agr ta` — присоединяем договор операции...
- `on ta.n_trx = t.n_trx` — ...по номеру операции. Операции без подходящего договора отпадают: это не наш торговый эквайринг или договор не прошёл условия.
- `join agr` — присоединяем договор с ИНН клиента...
- `on agr.n_agr = ta.n_agr` — ...по номеру договора.
- `where t.rn = 1` — из нескольких версий одной операции оставляем самую свежую.
- `"""` — конец текста `TRX_SELECT`.

### Ячейка 3. Запуск по месяцам

```python
with imp:
    imp.execute("set MEM_LIMIT=12g")
    if REBUILD:
        imp.execute(f"drop table if exists {FACT}")
    exists = len(imp.fetch("show tables in sandbox_ai like 'tmp_shestopalov_pt_trx'")) > 0
    done = []
    if exists:
        done = list(imp.fetch(f"select distinct substr(cast(date_t as string), 1, 7) as month from {FACT}")["month"])
    for d_first, d_next in MONTHS:
        month = d_first[:7]
        if month in done:
            print(month, "уже загружен, пропускаю")
            continue
        with_part = TRX_WITH.format(d_first=d_first, d_next=d_next)
        if exists:
            imp.execute(f"{with_part} insert into {FACT} {TRX_SELECT}")
        else:
            imp.execute(f"create table {FACT} as {with_part} {TRX_SELECT}")
            exists = True
        print(month, "готов")
```

- `with imp:` — открываем соединение с Impala на время блока.
- `imp.execute("set MEM_LIMIT=12g")` — разрешаем запросам использовать до 12 ГБ памяти на узел кластера. С лимитом по умолчанию запрос по месяцу операций может не уложиться.
- `if REBUILD:` / `imp.execute(f"drop table if exists {FACT}")` — только если переключатель включён, удаляем таблицу, чтобы собрать всё заново. Буква `f` перед кавычками разрешает подставлять переменные в фигурных скобках: `{FACT}` превратится в имя таблицы.
- `exists = len(imp.fetch("show tables in sandbox_ai like 'tmp_shestopalov_pt_trx'")) > 0` — проверяем, есть ли таблица: `show tables ... like` возвращает список таблиц с таким именем, `len(...) > 0` — список не пустой. В `exists` записывается `True` или `False`.
- `done = []` — список уже загруженных месяцев, пока пустой.
- `if exists: done = list(imp.fetch(...)["month"])` — если таблица есть, берём из неё все разные месяцы (`2026-08`, `2026-09`, …) и кладём их в `done`.
- `for d_first, d_next in MONTHS:` — повторяем блок ниже для каждого месяца из `MONTHS`; пара дат раскладывается в `d_first` и `d_next`.
- `month = d_first[:7]` — первые 7 символов даты: `2025-11`.
- `if month in done: print(...); continue` — месяц уже есть в таблице: пишем об этом и переходим к следующему, ничего не считая.
- `with_part = TRX_WITH.format(d_first=d_first, d_next=d_next)` — подставляем даты месяца в подготовительную часть запроса на место меток `{d_first}` и `{d_next}`.
- `if exists:` — таблица уже есть...
- `imp.execute(f"{with_part} insert into {FACT} {TRX_SELECT}")` — ...дописываем строки месяца. В Impala при вставке подготовительная часть `with` должна стоять перед `insert into`, а при создании таблицы — после `as`. Поэтому запрос хранится двумя кусками и склеивается в разном порядке.
- `else:` — таблицы ещё нет (первый запуск или `REBUILD = True`)...
- `imp.execute(f"create table {FACT} as {with_part} {TRX_SELECT}")` — ...создаём её из первого месяца.
- `exists = True` — теперь таблица есть, следующие месяцы будут дописываться.
- `print(month, "готов")` — печатаем, например, `2025-11 готов`, чтобы видеть ход сборки.

**Если запуск оборвался** (ошибка, кластер, разрыв соединения) — просто запустить ячейку ещё раз. Готовые месяцы будут пропущены, сборка продолжится с первого недостающего. Вставка месяца в Impala записывается целиком в конце запроса, поэтому прерванный месяц не оставляет половину строк; проверка в ячейке 4 это подтвердит (`rows_cnt = trx_cnt`, объём месяца в ряду с соседними).

### Ячейка 4. Проверка

```python
with imp:
    display(imp.fetch("""
select substr(cast(date_t as string), 1, 7) as month,
       count(*) as rows_cnt,
       count(distinct transaction_id) as trx_cnt
from sandbox_ai.tmp_shestopalov_pt_trx
group by 1
order by 1
"""))
```

- `with imp:` — открываем соединение.
- `display(imp.fetch("""` — выполняем запрос и показываем результат таблицей.
- `select substr(cast(date_t as string), 1, 7) as month,` — дату переводим в строку и берём первые 7 символов — год и месяц, например `2026-08`; поле называем `month`.
- `count(*) as rows_cnt,` — сколько строк в месяце.
- `count(distinct transaction_id) as trx_cnt` — сколько разных номеров операций в месяце.
- `from sandbox_ai.tmp_shestopalov_pt_trx` — из собранной таблицы операций.
- `group by 1` — группируем по первому полю в `select`, по месяцу.
- `order by 1` — сортируем по месяцу.
- `"""))` — конец текста запроса и закрывающие скобки `fetch` и `display`.

Как читать результат: `rows_cnt` и `trx_cnt` должны совпадать в каждом месяце — тогда каждая операция записана одной строкой и дублей нет. Сумма за три месяца должна совпасть с числом операций в старой витрине по ИНН. На первом запуске (август–октябрь): 7 689 761 + 7 326 111 + 7 338 607 = 22 354 479 — ровно как в старой витрине. После годовой сборки в результате 12 строк, с `2025-11` по `2026-10`; объёмы соседних месяцев должны быть сопоставимы, провал в одном месяце — повод проверить его.

Результат годовой сборки: 85 318 531 операция, дублей нет ни в месяце, ни по всей таблице. По месяцам от 5,9 млн (январь) до 7,9 млн (июль). Есть лишняя строка `2025-10` — 1 901 операция с 21 до 24 часов 31 октября: в источнике у них 1 ноября, `date_t` сдвинут на 3 часа назад. Сдвиг разбирается отдельно; до исправления часы операций в таблице на 3 часа раньше местного времени.

### Сборка за год

**Как сказать коллегам.** «Раньше факт собирался заново целиком при каждом запуске. Для года я перешёл на дозагрузку: каждый месяц дописывается отдельным запросом, уже загруженные месяцы не пересчитываются. Если сборка оборвётся, перезапуск продолжит с того месяца, где остановилась».

**Почему так, а не партиции.** Каждый месяц читает исходную таблицу операций `scd1_trx` — порядка 80–150 ГБ, от нескольких минут до получаса в зависимости от загрузки кластера. Год — 12 таких запросов. Главное — не терять готовые месяцы при сбое, а для этого достаточно проверки «какие месяцы уже есть». Партиции пробовали на трёх месяцах: логика работает, но код сложнее, а выигрыша по времени нет — время уходит на чтение `scd1_trx`.

**Чего пока нет.** Пересобрать один месяц, не трогая остальные, можно только вручную: удалить его строки нельзя (таблица не транзакционная), поэтому при необходимости — `REBUILD = True` и полная сборка. Если это понадобится регулярно, перейдём на партиции по месяцу.

### Вопросы, которые могут задать

**Почему MCC в чеке может отличаться от MCC точки?** MCC в терминале не хранится. Процессинг при каждой операции берёт текущий MCC точки и пишет его в чек. Если банк поменял точке код посреди периода, в чеках будут оба кода. Проверка `09_lineage_checks` показала: все расхождения (0,4% операций, 44 точки) — коды, которые были у точки раньше.

**Почему клиент берётся по договору, а не по точке?** Операция идёт клиенту по договору эквайринга. Проверка показала, что владелец точки по справочнику совпадает с клиентом договора у всех точек.

**Почему отказы не убираются?** Доля успешных операций сама по себе показатель для антифрода. Отказы отсекаются там, где нужны только успешные операции, — в профиле и тестах.

**Что поменялось по сравнению со старой `01_te_trx`?** MCC и профиль точки больше не подтягиваются в факт — это делает `acq_retl_02_outlet`. Дубли операции схлопываются целой самой свежей строкой, а не смесью полей разных версий. Факт собирается целиком, без промежуточных таблиц. Убраны лишние приведения типов и поля `type_t` и `payment_system`.

## 2. acq_retl_02_outlet — торговые точки

### Зачем

Собирает таблицу `sandbox_ai.tmp_shestopalov_pt_outlet`: одна строка — одна торговая точка (`retl_id`), по которой были операции в `acq_retl_01_trx`. Здесь решается, к какой группе MCC относится точка, и ставится флаг, что точке меняли MCC. Атрибуты точки — из справочника точек `ods_alpha.scd1_merchants`: в нём одна запись на номер точки `c_nmrc`.

### Ячейка 3. Сборка таблицы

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

#### Подзапрос `points` — точки из операций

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

#### Подзапрос `mcc_trx` — операции точки под каждым MCC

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

#### Подзапрос `mcc` — самый частый код и число кодов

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

#### Подзапрос `mcc_list` — все коды точки одной строкой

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

#### Итоговая выборка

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

### Ячейка 4. Проверка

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

### Вопросы, которые могут задать

**Почему группа по MCC из чеков, а не из справочника?** В справочнике только текущий код. Если точке сменили код посреди периода, по справочнику она попала бы в группу, в которой не работала большую часть времени.

**Почему у некоторых точек `mcc_period` пустой?** У точки были только отказы: успешных чеков нет, код за период определить не из чего.

**Почему `trx_cnt` больше суммы чисел в `mcc_trx_period`?** `trx_cnt` считает все операции, а `mcc_trx_period` — только успешные. Разница — отказы.

## 3. acq_retl_03_client — клиенты

### Зачем

Собирает таблицу `sandbox_ai.tmp_shestopalov_pt_client`: одна строка — один ИНН из операций. Здесь атрибуты клиента: ОКВЭД, форма собственности, регион регистрации, филиал, ОГРН, юридический адрес, зона ответственности и размер бизнеса, дата подключения к эквайрингу. Точки одного клиента получат в витрине одинаковые атрибуты клиента.

Источники:

- ЦФТ (схема `ods`) — ОКВЭД, форма, регион, филиал, ОГРН: от договора к карточке клиента и справочникам.
- OCRM (`ocrm_ul.s_org_ext`) — зона ответственности, по ней размер бизнеса.
- `ods_alpha.scd1_companies` — юридический адрес.
- `ods_alpha.scd1_agreements` — даты договоров эквайринга.

### Ячейка 3. Сборка таблицы

```python
with imp:
    imp.execute("drop table if exists sandbox_ai.tmp_shestopalov_pt_client")
    imp.execute("""
create table sandbox_ai.tmp_shestopalov_pt_client as
```

- `with imp:` — открываем соединение.
- `imp.execute("drop table if exists ...")` — удаляем прошлую версию таблицы клиентов.
- `create table sandbox_ai.tmp_shestopalov_pt_client as` — создаём таблицу из результата запроса ниже.

#### Подзапрос `agr` — договоры клиентов из операций

```sql
with agr as (
  select distinct f.inn, a.abs_agr_id, a.d_valid_from, c.c_jur_address
  from (select distinct inn, n_agr from sandbox_ai.tmp_shestopalov_pt_trx) f
  join ods_alpha.scd1_agreements a
    on a.n_agr = f.n_agr
  left join ods_alpha.scd1_companies c
    on c.n_cmp = a.n_cmp_client
  where coalesce(a.ods_deleted_flg, '0') <> '1'
),
```

- `with agr as (` — подзапрос `agr`.
- `select distinct f.inn, a.abs_agr_id, a.d_valid_from, c.c_jur_address` — ИНН, номер договора в ЦФТ (`abs_agr_id`, по нему ниже ищем договор в ЦФТ), дата начала договора и юридический адрес клиента. `distinct` убирает повторяющиеся строки.
- `from (select distinct inn, n_agr from sandbox_ai.tmp_shestopalov_pt_trx) f` — берём из операций уникальные пары «ИНН + договор», псевдоним `f`. Так читаем 22 млн операций один раз и получаем короткий список договоров.
- `join ods_alpha.scd1_agreements a on a.n_agr = f.n_agr` — присоединяем договоры эквайринга по номеру.
- `left join ods_alpha.scd1_companies c on c.n_cmp = a.n_cmp_client` — присоединяем карточку клиента за юридическим адресом; `left join` — договор не теряется, даже если адреса нет.
- `where coalesce(a.ods_deleted_flg, '0') <> '1'` — договор не удалён.
- `),` — конец подзапроса.

#### Подзапрос `cft` — атрибуты клиента в ЦФТ

```sql
cft as (
  select
    m.id as agr_id,
    okv.c_code as okved,
    fp.c_short_name as okopf,
    substring(cl.c_okato_code, 1, 2) as region,
    br.c_shortlabel as filial,
    corp.c_register_gos_reg_num_rec as ogrn
  from ods.scd1_z_r2_ip_merchants m
  left join ods.scd1_z_client cl
    on cl.id = m.c_cl_org
  left join ods.scd1_z_cl_corp corp
    on corp.id = m.c_cl_org
  left join ods.scd1_z_form_property fp
    on fp.id = corp.c_forma
  left join ods.scd1_z_depart dep
    on dep.id = m.c_depart
  left join ods.scd1_z_branch br
    on br.id = dep.c_filial
  left join ods.scd1_z_okved_period okvp
    on okvp.collection_id = cl.c_okved_in_period
   and okvp.c_main = '1'
   and okvp.c_date_end is null
  left join ods.scd1_z_okved okv
    on okv.id = okvp.c_okved
),
```

- `cft as (` — подзапрос `cft`: атрибуты клиента по каждому договору эквайринга в ЦФТ.
- `m.id as agr_id,` — номер договора в ЦФТ; по нему подзапрос соединится с `agr.abs_agr_id`.
- `okv.c_code as okved,` — код основного ОКВЭД, например `47.11`.
- `fp.c_short_name as okopf,` — организационно-правовая форма: ООО, ИП, АО.
- `substring(cl.c_okato_code, 1, 2) as region,` — регион регистрации клиента: первые 2 цифры ОКАТО.
- `br.c_shortlabel as filial,` — филиал банка, который ведёт договор.
- `corp.c_register_gos_reg_num_rec as ogrn` — ОГРН.
- `from ods.scd1_z_r2_ip_merchants m` — договоры эквайринга в ЦФТ, псевдоним `m`.
- `left join ods.scd1_z_client cl on cl.id = m.c_cl_org` — карточка клиента договора.
- `left join ods.scd1_z_cl_corp corp on corp.id = m.c_cl_org` — данные юрлица той же карточки: форма и ОГРН.
- `left join ods.scd1_z_form_property fp on fp.id = corp.c_forma` — справочник форм собственности: по коду формы получаем её название.
- `left join ods.scd1_z_depart dep on dep.id = m.c_depart` — подразделение банка, которое ведёт договор.
- `left join ods.scd1_z_branch br on br.id = dep.c_filial` — филиал этого подразделения.
- `left join ods.scd1_z_okved_period okvp on okvp.collection_id = cl.c_okved_in_period` — список ОКВЭД клиента с периодами действия...
- `and okvp.c_main = '1'` — ...только основной ОКВЭД...
- `and okvp.c_date_end is null` — ...и действующий сейчас: дата окончания пустая.
- `left join ods.scd1_z_okved okv on okv.id = okvp.c_okved` — справочник ОКВЭД: по ссылке получаем код.
- `),` — конец подзапроса. Все соединения `left join`: если какого-то атрибута нет, договор всё равно остаётся, а поле будет пустым.

#### Подзапрос `ocrm` — последняя запись клиента в OCRM

```sql
ocrm as (
  select inn, area, row_number() over (partition by inn order by created desc) as rn
  from (
    select regexp_replace(x_inn, '[^0-9]', '') as inn, replace(x_area_resp, ' ', '') as area, created
    from ocrm_ul.s_org_ext
    where coalesce(x_removed_flg, 'N') = 'N'
      and coalesce(x_duplicate_flg, 'N') = 'N'
  ) s
  where inn in (select inn from sandbox_ai.tmp_shestopalov_pt_trx)
),
```

- `ocrm as (` — подзапрос `ocrm`.
- `select inn, area, row_number() over (partition by inn order by created desc) as rn` — ИНН, зона ответственности и номер записи внутри ИНН от самой свежей (`created desc`) к старой. Дальше возьмём `rn = 1`.
- `from (` — читаем из вложенного запроса:
- `select regexp_replace(x_inn, '[^0-9]', '') as inn,` — ИНН из OCRM без лишних символов: `regexp_replace` удаляет всё, что не цифра (пробелы, буквы), чтобы ИНН совпал с ИНН из операций.
- `replace(x_area_resp, ' ', '') as area,` — зона ответственности без пробелов, чтобы сравнение ниже не зависело от того, как её набрали.
- `created` — дата создания записи.
- `from ocrm_ul.s_org_ext` — карточки организаций в OCRM.
- `where coalesce(x_removed_flg, 'N') = 'N'` — карточка не удалена...
- `and coalesce(x_duplicate_flg, 'N') = 'N'` — ...и не помечена как дубль.
- `) s` — конец вложенного запроса, псевдоним `s`.
- `where inn in (select inn from sandbox_ai.tmp_shestopalov_pt_trx)` — только клиенты из наших операций.
- `),` — конец подзапроса.

#### Подзапрос `zo` — зона ответственности

```sql
zo as (
  select
    inn,
    case
      when area like 'ДММБ%' or area like 'ДМСБ(ми%' then 'ДМ'
      when area like 'ДМСБ(ма%' or area like 'ДМСБ(ср%' or area like 'ДСБ%' then 'ДМСБ'
      when area like 'ДКБ%' then 'ДКБ'
      when area like 'ДРПА%' or area like 'ДРА%' then 'ДРПА'
      when lower(area) like 'неподлежит%' then 'Не подлежит сегментации'
    end as ssp_ocrm
  from ocrm
  where rn = 1
),
```

- `zo as (` — подзапрос `zo`.
- `select inn,` — ИНН.
- `case` — разбираем текст зоны ответственности на укрупнённые группы. `like 'ДММБ%'` — текст начинается с `ДММБ`, знак `%` — любые символы дальше.
- `when area like 'ДММБ%' or area like 'ДМСБ(ми%' then 'ДМ'` — микро- и малый бизнес → `ДМ`.
- `when area like 'ДМСБ(ма%' or area like 'ДМСБ(ср%' or area like 'ДСБ%' then 'ДМСБ'` — малый и средний бизнес → `ДМСБ`.
- `when area like 'ДКБ%' then 'ДКБ'` — крупный бизнес → `ДКБ`.
- `when area like 'ДРПА%' or area like 'ДРА%' then 'ДРПА'` — агробизнес → `ДРПА`.
- `when lower(area) like 'неподлежит%' then 'Не подлежит сегментации'` — `lower` переводит текст в строчные буквы, чтобы не зависеть от регистра.
- `end as ssp_ocrm` — конец разбора, поле `ssp_ocrm`. Если ни одно условие не подошло, поле пустое.
- `from ocrm where rn = 1` — только самая свежая запись по ИНН.
- `),` — конец подзапроса.

#### Подзапрос `first_sa` — дата подключения к эквайрингу

```sql
first_sa as (
  select c.c_inn as inn, min(a.d_valid_from) as date_acquiring
  from ods_alpha.scd1_agreements a
  join ods_alpha.scd1_companies c
    on c.n_cmp = a.n_cmp_client
  where a.acq_class = 'SA'
    and coalesce(a.ods_deleted_flg, '0') <> '1'
    and c.c_inn in (select inn from sandbox_ai.tmp_shestopalov_pt_trx)
  group by c.c_inn
)
```

- `first_sa as (` — подзапрос `first_sa`.
- `select c.c_inn as inn, min(a.d_valid_from) as date_acquiring` — ИНН и самая ранняя дата начала договора: с какого момента клиент вообще работает с эквайрингом РСХБ.
- `from ods_alpha.scd1_agreements a join ods_alpha.scd1_companies c on c.n_cmp = a.n_cmp_client` — договоры и карточки клиентов.
- `where a.acq_class = 'SA'` — любые договоры торгового эквайринга, не только те, по которым были операции в периоде.
- `and coalesce(a.ods_deleted_flg, '0') <> '1'` — договор не удалён.
- `and c.c_inn in (select inn from sandbox_ai.tmp_shestopalov_pt_trx)` — только клиенты из операций.
- `group by c.c_inn` — одна строка на ИНН.
- `)` — конец подзапроса.

#### Итоговая выборка

```sql
select
  agr.inn,
  max(cft.okved) as okved,
  max(cft.okopf) as okopf,
  max(cft.region) as region,
  max(cft.filial) as filial,
  max(cft.ogrn) as ogrn,
  max(agr.c_jur_address) as jur_address,
  max(zo.ssp_ocrm) as ssp_ocrm,
  case max(zo.ssp_ocrm)
    when 'ДМ' then 'Мелкий'
    when 'ДМСБ' then 'Средний'
    when 'ДКБ' then 'Крупный'
    else 'нет ЗО'
  end as business_size,
  max(fs.date_acquiring) as date_acquiring,
  min(agr.d_valid_from) as date_agr_current
from agr
left join cft
  on cft.agr_id = agr.abs_agr_id
left join zo
  on zo.inn = agr.inn
left join first_sa fs
  on fs.inn = agr.inn
group by agr.inn
""")
```

- `select agr.inn,` — ИНН клиента.
- `max(cft.okved) as okved,` и следующие `max(...)` — у клиента может быть несколько договоров, а нужна одна строка на ИНН. `max` выбирает одно непустое значение из всех договоров клиента. Обычно у всех договоров атрибуты одинаковые, потому что карточка клиента одна.
- `max(cft.okopf) as okopf, max(cft.region) as region, max(cft.filial) as filial, max(cft.ogrn) as ogrn,` — форма, регион регистрации, филиал, ОГРН.
- `max(agr.c_jur_address) as jur_address,` — юридический адрес.
- `max(zo.ssp_ocrm) as ssp_ocrm,` — зона ответственности.
- `case max(zo.ssp_ocrm) when 'ДМ' then 'Мелкий' when 'ДМСБ' then 'Средний' when 'ДКБ' then 'Крупный' else 'нет ЗО' end as business_size,` — размер бизнеса по зоне ответственности. Всё остальное, включая пустую зону, — `нет ЗО`.
- `max(fs.date_acquiring) as date_acquiring,` — дата первого договора эквайринга клиента.
- `min(agr.d_valid_from) as date_agr_current` — самая ранняя дата начала договоров, по которым были операции в периоде.
- `from agr` — основа — договоры клиентов из операций.
- `left join cft on cft.agr_id = agr.abs_agr_id` — атрибуты из ЦФТ по номеру договора в ЦФТ.
- `left join zo on zo.inn = agr.inn` — зона ответственности по ИНН.
- `left join first_sa fs on fs.inn = agr.inn` — дата подключения по ИНН.
- `group by agr.inn` — одна строка на ИНН.
- `""")` — конец текста запроса.

### Ячейка 4. Проверка

```sql
select count(*) as clients,
       count(distinct inn) as unique_inn,
       sum(case when okved is null then 1 else 0 end) as no_okved,
       sum(case when ssp_ocrm is null then 1 else 0 end) as no_zo
from sandbox_ai.tmp_shestopalov_pt_client
```

- `count(*) as clients,` — сколько строк.
- `count(distinct inn) as unique_inn,` — сколько разных ИНН. Должно совпасть с `clients`.
- `sum(case when okved is null then 1 else 0 end) as no_okved,` — у скольких клиентов не нашёлся ОКВЭД.
- `sum(case when ssp_ocrm is null then 1 else 0 end) as no_zo` — у скольких нет зоны ответственности.
- `from sandbox_ai.tmp_shestopalov_pt_client` — из собранной таблицы клиентов.

Результат запуска на годе: 7752 клиента, все ИНН уникальны. Без ОКВЭД — 16 (0,2%), без зоны ответственности — 32 (0,4%): у их точек в профиле будет `не заполнен` и `нет ЗО`. Размер бизнеса: Мелкий 6343, Средний 1245, Крупный 122, нет ЗО 42. «Нет ЗО» на 10 больше, чем клиентов без зоны: у этих 10 зона есть, но не ДМ, ДМСБ или ДКБ (вероятно, ДРПА). На августе–октябре было 5656 клиентов.

```sql
select business_size, count(*) as clients
from sandbox_ai.tmp_shestopalov_pt_client
group by business_size
order by clients desc
```

- `select business_size, count(*) as clients` — размер бизнеса и сколько клиентов такого размера.
- `from sandbox_ai.tmp_shestopalov_pt_client` — из таблицы клиентов.
- `group by business_size` — одна строка на размер.
- `order by clients desc` — сначала самый частый размер.

По этой таблице видно, сколько клиентов попадёт в каждую группу разреза «MCC + размер бизнеса». Результат запуска: Мелкий — 4617, Средний — 903, Крупный — 107, нет ЗО — 29. `нет ЗО` больше, чем `no_zo` (22): к 22 клиентам без записи в OCRM добавляются 7 с зоной, которая не переводится в размер, — агробизнес (`ДРПА`) или «не подлежит сегментации».

`region` — код региона по ОКАТО, а не автомобильный код: 28 — Тверская область, 50 — Новосибирская, 24 — Ивановская, 04 — Красноярский край, 93 — Тыва.

```sql
select *
from sandbox_ai.tmp_shestopalov_pt_client
limit 20
```

- `select *` — все поля таблицы.
- `limit 20` — первые 20 строк. Ограничение стоит в самом запросе, чтобы в тетрадку не загружалась вся таблица. Строки без сортировки — какие Impala отдаст первыми; это обзор, как выглядят данные.

### Вопросы, которые могут задать

**В чём разница между `02` и `03`?** `02` — атрибуты точки: MCC, адрес, регион точки. `03` — атрибуты клиента-юрлица: ОКВЭД, размер, регион регистрации. У клиента может быть несколько точек; атрибуты клиента у них общие.

**Почему регион есть и в `02`, и в `03`?** Регион точки — где она стоит. Регион клиента — где он зарегистрирован. У сети из другого региона они расходятся; для сравнения точек, например по ночным операциям, важен регион точки.

**Почему нет даты прихода клиента в банк?** Пробовали брать самую раннюю карточку клиента в OCRM, но у 1217 клиентов она создана 23.06.2016 (первичная загрузка OCRM), ещё у ~390 — 14–24.01.2025 (тоже массовая загрузка): это даты загрузки, а не прихода в банк. Надёжный источник уточняется у коллег; пока поле не добавлено.

**Почему ОКВЭД одинаковый у всех точек клиента?** ОКВЭД — атрибут юрлица, а не точки. Поэтому для группы точки основной признак — MCC, у каждой точки свой.

## 4. acq_retl_04_terminal — терминалы

### Зачем

Собирает таблицу `sandbox_ai.tmp_shestopalov_pt_terminal`: одна строка — один терминал, через который были операции. Для каждого терминала — модель устройства и даты установки и снятия: по ним можно смотреть операции в разрезе устройств и видеть, что терминал работал после даты снятия.

Источники: справочник терминалов `ods_alpha.scd1_pos_terminals` (даты) и справочник устройств `dwh.bmrt_bm_det_device` (модель).

### Ячейка 3. Сборка таблицы

```python
with imp:
    imp.execute("drop table if exists sandbox_ai.tmp_shestopalov_pt_terminal")
    imp.execute("""
create table sandbox_ai.tmp_shestopalov_pt_terminal as
```

- `with imp:` — открываем соединение.
- `imp.execute("drop table if exists ...")` — удаляем прошлую версию таблицы терминалов.
- `create table sandbox_ai.tmp_shestopalov_pt_terminal as` — создаём таблицу из результата запроса ниже.

#### Подзапрос `terminal` — последняя запись терминала

```sql
with terminal as (
  select
    t.c_nter, t.d_ter_install, t.d_ter_close,
    row_number() over (partition by t.c_nter order by t.d_ter_install desc nulls last) as rn
  from ods_alpha.scd1_pos_terminals t
  where t.c_nter in (select id_pos_terminal from sandbox_ai.tmp_shestopalov_pt_trx)
    and coalesce(t.ods_deleted_flg, '0') <> '1'
),
```

- `with terminal as (` — подзапрос `terminal`.
- `select t.c_nter, t.d_ter_install, t.d_ter_close,` — номер терминала, дата установки, дата снятия.
- `row_number() over (partition by t.c_nter order by t.d_ter_install desc nulls last) as rn` — у одного терминала может быть несколько записей, например его переустанавливали. Нумеруем записи внутри терминала от самой поздней установки к ранней; `nulls last` — записи без даты установки в конец. Дальше возьмём `rn = 1` — последнюю установку.
- `from ods_alpha.scd1_pos_terminals t` — справочник терминалов, псевдоним `t`.
- `where t.c_nter in (select id_pos_terminal from sandbox_ai.tmp_shestopalov_pt_trx)` — только терминалы, через которые были наши операции.
- `and coalesce(t.ods_deleted_flg, '0') <> '1'` — запись не удалена.
- `),` — конец подзапроса.

#### Подзапрос `device` — справочник устройств с очищенными номерами

```sql
device as (
  select
    regexp_replace(upper(trim(cast(id_device as string))), '^0+', '') as id_key,
    regexp_replace(upper(trim(cast(code_device as string))), '^0+', '') as code_key,
    model_device
  from dwh.bmrt_bm_det_device
  where lower(trim(model_device)) not in ('', 'none', 'nan', 'null', '<null>', 'nat')
),
```

- `device as (` — подзапрос `device`.
- `regexp_replace(upper(trim(cast(id_device as string))), '^0+', '') as id_key,` — номер устройства, приведённый к единому виду. Читается изнутри наружу: `cast(... as string)` — в строку; `trim` — убрать пробелы по краям; `upper` — в верхний регистр; `regexp_replace(..., '^0+', '')` — убрать нули в начале (`^` — начало строки, `0+` — один или несколько нулей). Так `00012ab ` и `12AB` дадут одинаковый ключ `12AB`. В справочнике устройств и в справочнике терминалов номера записаны по-разному, без очистки они не совпадут.
- `regexp_replace(upper(trim(cast(code_device as string))), '^0+', '') as code_key,` — то же для второго номера устройства `code_device`.
- `model_device` — модель устройства.
- `from dwh.bmrt_bm_det_device` — справочник устройств.
- `where lower(trim(model_device)) not in ('', 'none', 'nan', 'null', '<null>', 'nat')` — отбрасываем записи, где вместо модели пусто или записано слово-заглушка: `none`, `null` и т.п. `lower` — в строчные буквы, чтобы `NULL` и `null` отсеялись одинаково.
- `),` — конец подзапроса.

#### Подзапросы `by_id` и `by_code` — одна модель на номер

```sql
by_id as (
  select id_key, max(model_device) as model_device from device group by id_key
),
by_code as (
  select code_key, max(model_device) as model_device from device group by code_key
)
```

- `by_id as (select id_key, max(model_device) as model_device from device group by id_key),` — одна строка на номер `id_key` с моделью. Если на один номер в справочнике несколько записей, `max` берёт одну модель, чтобы при соединении строки терминала не размножились.
- `by_code as (... group by code_key)` — то же по номеру `code_key`.

#### Итоговая выборка

```sql
select
  t.c_nter as id_pos_terminal,
  coalesce(i.model_device, c.model_device) as version,
  t.d_ter_install as date_on,
  t.d_ter_close as date_off
from terminal t
left join by_id i
  on i.id_key = regexp_replace(upper(trim(t.c_nter)), '^0+', '')
left join by_code c
  on c.code_key = regexp_replace(upper(trim(t.c_nter)), '^0+', '')
where t.rn = 1
""")
```

- `t.c_nter as id_pos_terminal,` — номер терминала, называем так же, как в таблице операций.
- `coalesce(i.model_device, c.model_device) as version,` — модель: сначала найденная по `id_device`; если там пусто, по `code_device`. `coalesce` возвращает первое непустое значение.
- `t.d_ter_install as date_on, t.d_ter_close as date_off` — даты установки и снятия.
- `from terminal t` — основа — терминалы из операций.
- `left join by_id i on i.id_key = regexp_replace(upper(trim(t.c_nter)), '^0+', '')` — ищем модель по `id_device`. Номер терминала очищаем тем же способом, что и номера устройств, иначе ключи не совпадут.
- `left join by_code c on c.code_key = ...` — ищем модель по `code_device`.
- `where t.rn = 1` — только последняя запись терминала.
- `""")` — конец текста запроса.

### Ячейка 4. Проверка

```sql
select count(*) as terminals,
       count(distinct id_pos_terminal) as unique_terminals,
       sum(case when version is null then 1 else 0 end) as no_model
from sandbox_ai.tmp_shestopalov_pt_terminal
```

- `count(*) as terminals,` — сколько строк.
- `count(distinct id_pos_terminal) as unique_terminals,` — сколько разных терминалов. Должно совпасть с `terminals`.
- `sum(case when version is null then 1 else 0 end) as no_model` — у скольких терминалов не нашлась модель.
- `from sandbox_ai.tmp_shestopalov_pt_terminal` — из собранной таблицы.

Результат запуска на годе: 16 153 терминала, все уникальны, модель найдена у всех. Чаще всего PAX S300 (3346) и D230 e4gbtwifi (3068). На августе–октябре было 9698 терминалов.

```sql
select version, count(*) as terminals
from sandbox_ai.tmp_shestopalov_pt_terminal
group by version
order by terminals desc
limit 15
```

- `select version, count(*) as terminals` — модель и сколько терминалов этой модели.
- `group by version` — одна строка на модель.
- `order by terminals desc` — сначала самые распространённые.
- `limit 15` — топ-15 моделей.

Результат запуска: чаще всего PAX S300 (2407), D230 (1913 + 836 в другой комплектации), aQsi-5Ф (1220), PAX S80 (1086). Это смесь пин-пэдов, которые подключаются к кассе магазина (PAX S300, Ingenico IPP320), автономных POS-терминалов и смарт-касс со встроенным эквайрингом (aQsi).

```sql
select *
from sandbox_ai.tmp_shestopalov_pt_terminal
limit 20
```

- `select * ... limit 20` — все поля, первые 20 строк: как выглядят данные терминалов.

### Вопросы, которые могут задать

**Зачем чистить номера?** Справочник терминалов и справочник устройств ведут разные системы: где-то номер с ведущими нулями, где-то с пробелом или в нижнем регистре. Без очистки часть терминалов осталась бы без модели.

**Почему два способа поиска модели?** В справочнике устройств номер терминала может лежать в `id_device` или в `code_device`. Сначала ищем по первому, недостающее добираем по второму.

**Что будет с терминалом, которого нет в справочнике терминалов?** Его не будет в этой таблице, а у его операций в витрине поля терминала останутся пустыми. Сами операции не теряются: в `05` терминал присоединяется через `left join`.

## 5. acq_retl_05_mart — витрина

### Зачем

Собирает итоговую витрину `sandbox_ai.tmp_shestopalov_pt_mart`: одна строка — одна операция, к которой подписаны атрибуты точки, клиента и терминала. На этой таблице строится профиль точек в `acq_retl_06_profile`. Своих расчётов в тетрадке почти нет: соединение четырёх таблиц и флаг `mcc_mismatch`.

### Ячейка 3. Сборка витрины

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

#### Поля операции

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

#### Поля точки и флаг расхождения MCC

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

#### Поля клиента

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

#### Поля терминала

```sql
  t.version,
  t.date_on,
  t.date_off
```

- `t.version, t.date_on, t.date_off` — модель устройства, даты установки и снятия терминала из `acq_retl_04_terminal`. После последнего поля запятой нет.

#### Соединение таблиц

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

### Ячейка 4. Проверка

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

### Вопросы, которые могут задать

**Зачем отдельная витрина, если всё есть в четырёх таблицах?** Чтобы профиль и анализ читали одну таблицу и не повторяли соединения в каждом запросе.

**Почему `mcc_mismatch` сравнивает с текущим MCC, а не с `mcc_period`?** Флаг показывает, что код в чеке отличается от того, что сейчас записано у точки в справочнике. У точек, которым меняли MCC, такие операции ожидаемы — это след смены кода. Поэтому рядом лежит `mcc_changed`: расхождения у точки с `mcc_changed = 1` сами по себе не подозрительны.

## 6. acq_retl_06_profile — профиль точки

### Зачем

Собирает таблицу `sandbox_ai.tmp_shestopalov_pt_profile`: одна строка — одна торговая точка, в ней показатели её операций за период и признаки, по которым точка попадает в группы для сравнения. Это вход для анализа: на профиле строятся сравнения точки с похожими точками и поиск подозрительных.

Источники — наши таблицы: витрина `tmp_shestopalov_pt_mart` (операции), точки `tmp_shestopalov_pt_outlet`, клиенты `tmp_shestopalov_pt_client`.

### Ячейка 3. Сборка профиля

```python
with imp:
    imp.execute("drop table if exists sandbox_ai.tmp_shestopalov_pt_profile")
    imp.execute("""
create table sandbox_ai.tmp_shestopalov_pt_profile as
```

- `with imp:` — открываем соединение.
- `imp.execute("drop table if exists ...")` — удаляем прошлую версию профиля.
- `create table sandbox_ai.tmp_shestopalov_pt_profile as` — создаём профиль из результата запроса.

#### Подзапрос `trx` — операции с подготовленными полями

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

#### Подзапрос `agg` — показатели операций точки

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

#### Подзапрос `monthly` — оборот точки по месяцам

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

#### Подзапрос `size_calc` — типичный месяц и разброс по месяцам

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

#### Подзапрос `codes` — все MCC из чеков точки

```sql
codes as (
  select retl_id, group_concat(distinct cast(mcc_check as string), ',') as mcc_trx_codes
  from trx
  group by retl_id
),
```

- `select retl_id, group_concat(distinct cast(mcc_check as string), ',') as mcc_trx_codes` — все разные MCC из чеков точки через запятую, например `5411,5499`. `distinct` — каждый код один раз; `cast(... as string)` — склеивать можно только строки.
- `from trx group by retl_id` — одна строка на точку.

#### Подзапрос `attr` — признаки точки и клиента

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

#### Подзапросы `zo_share`, `bank_share`, `size_rank`, `sized` — размер точки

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

#### Итоговая выборка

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

### Ячейка 4. Проверка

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

### Вопросы, которые могут задать

**Почему медиана приближённая?** Точная медиана требует отсортировать все суммы каждой точки. `appx_median` в Impala быстрее и на наших объёмах отличается от точной незначительно.

**Почему интервалы в секундах и что с ночными перерывами?** Секунды — результат вычитания дат через `unix_timestamp`. Средний интервал сильно растягивают ночи и выходные, поэтому рядом есть медианный: он показывает типичную паузу между покупками в рабочее время.

**Почему `min_amount` часто 1 ₽?** Минимум считается по всем операциям, включая отказы и проверочные операции терминала. Если нужен минимальный реальный чек, считать надо по успешным операциям.

**Почему группа региона только 04, 45 и «прочие»?** Чтобы группы были достаточно большими для сравнения. В отдельном регионе точек одного MCC часто единицы — норму по ним не построить.

**Почему `var_amount`, если есть `std_amount`?** Дисперсия — квадрат стандартного отклонения, новой информации не несёт. Добавлена по запросу продукта.

**Как используется дисперсия?** Через производные от неё. `cv_month` — коэффициент вариации месячного оборота (стандартное отклонение, делённое на среднее): в `07` сравнивается с медианой группы и показывает точки с всплесками. Стандартное отклонение прошлых месяцев точки — в `07` основа z-оценки «точка против своей истории». `cv_amount` (разброс чеков) остаётся в профиле, но в проверках не участвует.

**Почему размер точки — по долям ЗО внутри MCC, а не пороги в рублях?** Единые пороги делают почти все кофейни «Микро», а почти все автосалоны «ДКБ» — тогда разрез «MCC + размер» ничего не добавляет к MCC. Доли ЗО внутри MCC сохраняют банковскую структуру мелкого, среднего и крупного бизнеса, а класс точке дают по её собственному обороту.

**Зачем два размера — `business_size` и `outlet_size`?** ЗО — признак клиента, одинаковый у всех его точек. Расчётный размер — признак точки. Сравнение двух показывает, например, маленькие точки крупных клиентов. Третье похожее поле, `slice_mcc_size`, — не размер, а название группы сравнения в разрезе «MCC + размер»: MCC и `outlet_size` через вертикальную черту. В выгрузках `07` ЗО показывается банковскими названиями в столбце `зо_клиента`.

**Почему размер по типичному месяцу, а не за год или помесячно?** Тестам нужна одна группа на весь период, поэтому размер один. Сумма за год занижает размер недавно открытых точек, поэтому берётся медиана по месяцам работы.

## 7. acq_retl_07_outlet_tests — точка против своей группы

### Зачем

Находит торговые точки, которые заметно отличаются от похожих точек, и выгружает их списком на проверку. Похожие — точки той же группы в одном из трёх разрезов: MCC, MCC + регион, MCC + размер точки. Результат — Excel: подозрительные точки, все проверки, нормы групп, и широкая таблица всех точек.

Вход: профиль `tmp_shestopalov_pt_profile` (`06`) и операции `tmp_shestopalov_pt_trx` (`01`). Тетрадка ничего не пишет в базу, всё считается в pandas.

Проверок четыре: чеки по суммам, всплеск месячного оборота против группы, точка против своей истории, ночь. Убраны (по сравнению с прошлой версией) Манн–Уитни, хи-квадрат по часам, косинус по портрету, ровность чеков и разрез по ОКВЭД: они дублировали друг друга, давали ложные срабатывания или были трудны для объяснения. Для точек с отметкой «ночь» есть отдельная проверка: не объясняется ли ночь московским временем терминала (ячейка «Ночь: местное или московское время»).

### Ячейка 3. Параметры и профиль

```python
import warnings

import numpy as np
import pandas as pd
from pathlib import Path

warnings.filterwarnings("ignore", category=RuntimeWarning)
pd.options.display.float_format = lambda x: f"{x:,.0f}".replace(",", " ") if abs(x) >= 1000 else f"{x:.3f}"
```

- `import warnings`, `numpy as np`, `pandas as pd`, `Path` — библиотеки: предупреждения, вычисления с массивами, таблицы, пути к файлам.
- `warnings.filterwarnings("ignore", category=RuntimeWarning)` — скрываем технические предупреждения вида «медиана пустого набора»: у части точек нет месячного разброса, результат там просто пустой.
- `pd.options.display.float_format = ...` — как печатать дробные числа: от 1000 — с пробелами между разрядами без дробной части (`1 250 000`), меньше — с тремя знаками (`0.437`).

```python
PERIOD = "2025_11_2026_10"
MIN_OUTLETS = 30
TEST_MIN_OPS = 30
KS_MIN = 0.5
CV_HIGH = 3
Z_MIN = 3
MONTH_MIN = 6
NIGHT_HOURS = 6
NIGHT_MIN_SHARE = 0.10
NIGHT_RATIO = 3
NIGHT_OK_MCC = {"5812", "5813", ...}
```

- `PERIOD` — подпись периода в именах файлов Excel.
- `MIN_OUTLETS = 30` — группа проверяется, если в ней от 30 точек; норма для точки — минимум по 29 точкам других клиентов.
- `TEST_MIN_OPS = 30` — точка проверяется, если у неё от 30 успешных операций: по меньшему числу доли чеков случайны.
- `KS_MIN = 0.5` — порог разрыва долей чеков для флага «чеки».
- `CV_HIGH = 3` — порог всплеска: разброс месячного оборота втрое больше, чем у типичной точки группы.
- `Z_MIN = 3` — порог истории: оборот последнего месяца выше среднего прошлых месяцев на 3 стандартных отклонения и больше.
- `MONTH_MIN = 6` — всплеск и история проверяются, если точка работала от 6 месяцев: по двум-трём месяцам разброс ничего не говорит.
- `NIGHT_HOURS = 6`, `NIGHT_MIN_SHARE = 0.10`, `NIGHT_RATIO = 3` — ночь — с 0 до 6 часов; отметка, если ночью от 10% операций и минимум втрое больше, чем в группе.
- `NIGHT_OK_MCC` — коды, для которых ночная работа нормальна: рестораны, бары, фастфуд, гостиницы, АЗС, такси, кино, развлечения.

```python
SLICES = [
    ("MCC", "mcc_code"),
    ("MCC + регион", "slice_mcc_region"),
    ("MCC + размер точки", "slice_mcc_size"),
]
NUM_COLS = ["tx_count", "turnover", "median_amount", "median_month_turnover", "active_months", "cv_month"]
```

- `SLICES` — три разреза: название и поле профиля, по которому точка попадает в группу.
- `NUM_COLS` — поля профиля, которые нужно превратить в числа: из базы они могут прийти как текст или десятичный тип.

```python
with imp:
    profile = imp.fetch("select * from sandbox_ai.tmp_shestopalov_pt_profile")

for col in ("retl_id", "inn", "mcc_code", "region"):
    profile[col] = profile[col].astype(str)
for col in NUM_COLS:
    profile[col] = pd.to_numeric(profile[col], errors="coerce")
profile_all = profile.copy()
profile = profile.loc[profile["mcc_code"] != "не заполнен"].copy()
info = profile.set_index("retl_id")
```

- `profile = imp.fetch(...)` — весь профиль точек в таблицу pandas.
- `astype(str)` — коды и номера переводим в строки, чтобы `5411` и `"5411"` не считались разными.
- `pd.to_numeric(..., errors="coerce")` — числовые поля в числа; то, что не превращается, становится пустым.
- `profile_all = profile.copy()` — копия всех точек для широкой таблицы.
- `profile = profile.loc[profile["mcc_code"] != "не заполнен"]` — убираем точки без MCC (только отказы): их не с кем сравнивать.
- `info = profile.set_index("retl_id")` — та же таблица с номером точки в качестве ключа: удобно брать поля точки по номеру.

### Ячейка 5. Названия кодов

Справочники `MCC_NAMES` (код MCC → название) и `REGION_NAMES` (код ОКАТО → регион) и три функции: `mcc_label` — «5411 продуктовые магазины», `region_label` — «04 Красноярский край», `value_label` — подпись группы в разрезе, например «5411 продуктовые магазины | 04 Красноярский край».

### Ячейка 7. Численность групп

```python
rows = []
for slice_name, col in SLICES:
    for value, n in profile[col].astype(str).value_counts().items():
        rows.append({"разрез": slice_name, "группа": value, "название": value_label(slice_name, value), "точек": int(n)})
coverage = pd.DataFrame(rows)
usable = coverage.loc[coverage["точек"] >= MIN_OUTLETS]
```

- Для каждого разреза `value_counts()` считает, сколько точек в каждой группе; каждая группа — строка в `rows`.
- `coverage` — таблица всех групп; `usable` — группы от 30 точек, только они проверяются.

Дальше сводка по разрезам (`групп`, `точек`, `групп_от_30_точек`, `точек_в_них`) и список проверяемых групп. Как читать: `точек_в_них` — сколько точек вообще можно проверить в этом разрезе. В «MCC + размер точки» группы втрое меньше, чем в «MCC», поэтому проверяемых групп меньше.

### Ячейка 9. Операции по суммам, часам и месяцам

`HIST_SQL` — один запрос к операциям без отказов: для каждой точки сколько операций в каждой из 18 корзин суммы (`case when sum_t < 100 then 0 ... else 17 end`) и в каждом часе суток (`hour(date_t)`). Две части склеены `union all`, поле `kind` говорит, что это — `amount` или `hour`.

`MONTH_SQL` — оборот каждой точки по месяцам, без отказов.

```python
amount = hist.loc[hist["kind"] == "amount"].pivot_table(index="retl_id", columns="bin", values="cnt", aggfunc="sum", fill_value=0)
amount = amount.reindex(columns=range(len(AMOUNT_LABELS)), fill_value=0)
hours = ...
peak = month_turn.sort_values("turnover").groupby("retl_id").tail(1).set_index("retl_id")
```

- `pivot_table(...)` — разворачиваем в таблицу: строка — точка, столбец — корзина суммы, значение — число операций.
- `reindex(columns=range(18), fill_value=0)` — все 18 столбцов на месте, даже если корзина ни у кого не встретилась.
- `hours` — то же по 24 часам.
- `peak` — для каждой точки месяц с наибольшим оборотом: сортируем по обороту и берём последнюю строку каждой точки.

Дальше — история точки для z-оценки:

```python
LAST_MONTH = month_turn["month"].max()
by_month = month_turn.pivot_table(index="retl_id", columns="month", values="turnover")
last_turn = by_month[LAST_MONTH]
prev = by_month.drop(columns=LAST_MONTH)
prev_mean = prev.mean(axis=1)
prev_std = prev.std(axis=1)
own_z = ((last_turn - prev_mean) / prev_std.where(prev_std > 0)).where(prev.notna().sum(axis=1) >= MONTH_MIN - 1)
```

- `LAST_MONTH = month_turn["month"].max()` — последний месяц периода, например `2026-10`. Строки вида `2026-10` сортируются как даты, поэтому `max()` даёт самый поздний месяц.
- `by_month = ....pivot_table(...)` — таблица: строка — точка, столбец — месяц, значение — оборот. Месяцы без успешных операций остаются пустыми.
- `last_turn = by_month[LAST_MONTH]` — оборот каждой точки в последнем месяце.
- `prev = by_month.drop(columns=LAST_MONTH)` — все остальные месяцы: история точки.
- `prev_mean = prev.mean(axis=1)` — средний оборот прошлых месяцев точки; пустые месяцы не учитываются.
- `prev_std = prev.std(axis=1)` — стандартное отклонение прошлых месяцев: насколько обычно месяцы точки отличаются от её среднего.
- `own_z = (last_turn - prev_mean) / prev_std` — z-оценка: на сколько стандартных отклонений последний месяц выше обычного. Пример: прошлые месяцы около 500 тыс. ± 50 тыс., последний — 800 тыс.; z = (800 − 500) / 50 = 6.
- `prev_std.where(prev_std > 0)` — если все прошлые месяцы одинаковые (отклонение 0), делить нельзя — z пустой.
- `.where(prev.notna().sum(axis=1) >= MONTH_MIN - 1)` — z считается, только если у точки минимум 5 прошлых месяцев с операциями; у остальных пусто.

### Ячейка 11. Проверки

Перед ячейкой — таблица проверок и порогов. Ключевая идея — **норма без своих**: для каждой точки норма группы собирается без неё самой и без других точек её клиента (того же ИНН). Иначе сеть из 50 точек сама задаёт норму своей группы и выглядит «нормальной».

```python
def check_group(members, owners):
    p = amount.loc[members].to_numpy(dtype=float)
    ops = p.sum(axis=1)
    cdf = (p / ops[:, None]).cumsum(axis=1)
    share = p / ops[:, None]
    h = hours.reindex(members).fillna(0).to_numpy(dtype=float)
    night = h[:, :NIGHT_HOURS].sum(axis=1) / np.maximum(h.sum(axis=1), 1)
    med = info.loc[members, "median_amount"].to_numpy(dtype=float)
    cv_m = info.loc[members, "cv_month"].where(info.loc[members, "active_months"] >= MONTH_MIN).to_numpy(dtype=float)
```

- `check_group(members, owners)` — проверяет все точки одной группы. `members` — номера точек, `owners` — их ИНН.
- `p` — операции точек по корзинам суммы, `ops` — всего операций у каждой точки.
- `share = p / ops[:, None]` — доли: какая часть чеков точки попала в каждую корзину.
- `cdf = ....cumsum(axis=1)` — накопленные доли: какая часть чеков меньше границы каждой корзины. Например, 0,9 в корзине «700–1000» — 90% чеков до 1000 ₽.
- `night` — доля операций точки с 0 до 6 часов. `np.maximum(..., 1)` защищает от деления на ноль.
- `med` — медианный чек точек группы из профиля.
- `cv_m = ....where(active_months >= MONTH_MIN)` — разброс месяцев, но только у точек, работавших от 6 месяцев; у остальных пусто.

```python
    rows = []
    for i, rid in enumerate(members):
        rest = owners != owners[i]
        if rest.sum() < MIN_OUTLETS - 1:
            continue
        norm_cdf = share[rest].mean(axis=0).cumsum()
        rows.append({
            "retl_id": rid,
            "inn": owners[i],
            "точек_в_норме": int(rest.sum()),
            "операций": int(ops[i]),
            "ks_d": float(np.abs(cdf[i] - norm_cdf).max()),
            "чек_к_группе": med[i] / np.nanmedian(med[rest]),
            "разброс_месяцев_к_группе": cv_m[i] / np.nanmedian(cv_m[rest]),
            "ночь_доля": night[i],
            "ночь_доля_группы": night[rest].mean(),
        })
    return pd.DataFrame(rows)
```

- `for i, rid in enumerate(members):` — по очереди каждая точка группы; `i` — её порядковый номер, `rid` — номер точки.
- `rest = owners != owners[i]` — отметка для каждой точки группы: `True`, если она другого клиента. Это и есть «норма без своих».
- `if rest.sum() < MIN_OUTLETS - 1: continue` — если точек других клиентов меньше 29, норма ненадёжна — точку пропускаем.
- `norm_cdf = share[rest].mean(axis=0).cumsum()` — норма: средние доли чеков по корзинам у точек других клиентов (у каждой точки одинаковый вес), затем накопленные.
- `ks_d = max |cdf точки − cdf нормы|` — самый большой разрыв накопленных долей, от 0 до 1 (статистика Колмогорова–Смирнова). Пример: у группы 90% чеков до 1000 ₽, у точки — 20%; разрыв 0,7.
- `чек_к_группе` — медианный чек точки к медиане медианных чеков группы: 2,0 — вдвое крупнее, 0,5 — вдвое мельче. `np.nanmedian` — медиана без пустых значений.
- `разброс_месяцев_к_группе` — `cv_month` точки к медиане группы: 1 — работает по месяцам так же ровно, как типичная точка группы, 4 — вчетверо неровнее.
- `ночь_доля`, `ночь_доля_группы` — доля ночных операций у точки и в среднем у точек других клиентов.
- `return pd.DataFrame(rows)` — строка на каждую проверенную точку.

```python
def explain(row): ...
```

- `explain` собирает фразу «что выбивается» из сработавших проверок, например: «чеки устроены иначе (разрыв 0,62), медианный чек крупнее: 3,40 от группы; всплеск оборота: 2026-03 — 5,1 млн при обычном месяце 380 тыс, разброс месяцев в 4,2 раза больше группы; 2026-10: оборот 4,8 млн при обычном 600 тыс (z = 5,1)».

```python
ops_total = amount.sum(axis=1)
pieces = []
for slice_name, col in SLICES:
    for value, outlets in profile.groupby(col)["retl_id"]:
        if value.endswith("нет оборота"):
            continue
        members = [m for m in outlets if ops_total.get(m, 0) >= TEST_MIN_OPS]
        if len(members) < MIN_OUTLETS:
            continue
        part = check_group(members, info.loc[members, "inn"].to_numpy())
        ...
        pieces.append(part)
tests = pd.concat(pieces, ignore_index=True)
```

- `ops_total` — успешных операций у каждой точки.
- Двойной цикл: по каждому разрезу и каждой группе в нём (`groupby(col)`).
- `members = [...]` — точки группы с 30 операциями и больше; если таких меньше 30, группу пропускаем.
- `check_group(...)` — проверяем группу; к результату дописываются разрез, группа, её название и размер.
- `tests = pd.concat(...)` — все проверки в одну таблицу: строка — точка в одном разрезе.

```python
tests["флаг_чеки"] = (tests["ks_d"] >= KS_MIN).astype(int)
tests["флаг_всплеск"] = (tests["разброс_месяцев_к_группе"] >= CV_HIGH).astype(int)
tests["z_месяца"] = tests["retl_id"].map(own_z)
tests["последний_месяц"] = tests["retl_id"].map(last_turn)
tests["среднее_прошлых"] = tests["retl_id"].map(prev_mean)
tests["флаг_история"] = (tests["z_месяца"] >= Z_MIN).astype(int)
tests["флагов"] = tests[["флаг_чеки", "флаг_всплеск", "флаг_история"]].sum(axis=1)
tests["ночь"] = ((tests["ночь_доля"] >= NIGHT_MIN_SHARE) & (tests["ночь_доля"] >= NIGHT_RATIO * tests["ночь_доля_группы"])).astype(int)
```

- Каждый флаг — 1, если условие выполнено, иначе 0. `&` — «и».
- `.map(own_z)`, `.map(last_turn)`, `.map(prev_mean)` — подставляем каждой строке z-оценку, оборот последнего месяца и средний прошлый месяц её точки. История от группы не зависит, поэтому у точки эти значения одинаковы во всех разрезах.
- `флаг_история` — 1, если `z_месяца >= 3`. У точек без истории z пустой, флаг 0.
- `флагов` — сколько из трёх проверок (чеки, всплеск, история) сработало в этом разрезе, 0–3.
- `ночь` — отдельная отметка.
- Дальше к каждой проверке подписываются месяц пика, его оборот и типичный месяц точки, и фраза `что_выбивается`.

```python
hit = tests.loc[(tests["флагов"] > 0) | (tests["ночь"] == 1)].copy()
flagged = hit.groupby(["retl_id", "inn"]).agg(...)
```

- `hit` — проверки, где хоть что-то сработало.
- `flagged` — одна строка на точку: в скольких разрезах есть флаги (`разрезов_с_флагами`), наибольшее число флагов в одном разрезе (`флагов`), ночь, наибольший разрыв чеков и все фразы через ` | `.
- `ночь_нетипична` — ночь отмечена, а MCC точки не из «ночных».
- `точек_у_клиента`, `подозрительных_точек_у_клиента` — сколько точек у клиента и сколько из них подозрительных. Если у сети выбиваются все точки — скорее формат клиента; если одна из многих — повод смотреть именно её.

Как читать вывод: таблица по разрезам показывает, сколько точек проверено и сколько раз сработала каждая проверка; ниже — 30 точек с наибольшим числом флагов и 30 ночных точек (сначала с нетипичной ночью).

### Ночь: местное или московское время

Часовой пояс точки в справочнике (`time_offset` в `scd1_merchants`) не заполнен, и мы не знаем, по какому времени пишет терминал. Если терминал в Кемерово (МСК+4) работает по московскому времени, его утренние операции в 6–9 часов по местному записываются как 2–5 часов — и точка выглядит «ночной». Ячейка проверяет это для каждой точки с отметкой «ночь».

```python
def tz_label(region):
    off = REGION_MSK_OFFSET.get(region)
    ...
night_tests["сдвиг"] = night_tests["retl_id"].map(info["region"]).map(REGION_MSK_OFFSET)
for rid, off in ...:
    h = np.roll(hours.loc[rid].to_numpy(dtype=float), int(off))
    msk_share[rid] = h[:NIGHT_HOURS].sum() / max(h.sum(), 1)
```

- `REGION_MSK_OFFSET` — словарь в ячейке с названиями: код региона ОКАТО → разница с Москвой в часах. Например, `"32": 4` — Кемеровская обл. МСК+4, `"27": -1` — Калининград. Якутия — по Якутску.
- `tz_label` — подпись пояса: `МСК`, `МСК+4`, `МСК-1`.
- `night_tests` — проверки «точка × разрез» только для точек с отметкой «ночь».
- `сдвиг` — разница с Москвой для региона точки.
- `np.roll(часы, сдвиг)` — сдвигаем 24 часовые корзины точки на `сдвиг` вправо: операции, записанные в 2 часа, переезжают в 6 часов. Это гипотеза «терминал на московском времени, местный час = час в данных + сдвиг». Что уходит за 23 часа, возвращается в начало суток.
- `msk_share` — доля операций с 0 до 6 часов по местному времени при этой гипотезе.

```python
night_tests["ночь_если_мск"] = (
    (night_tests["ночь_доля_если_мск"] >= NIGHT_MIN_SHARE)
    & (night_tests["ночь_доля_если_мск"] >= NIGHT_RATIO * night_tests["ночь_доля_группы"])
).astype(int)
```

- То же правило, что и для обычной ночи: от 10% и минимум втрое больше группы. Группа — как в основной проверке: мы проверяем, не настроен ли неверно терминал именно этой точки, а не всей группы.
- По точке берём максимум по разрезам: если хоть в одном разрезе ночь остаётся — она остаётся.

`ночь_вывод`:
- «объясняется московским временем терминала» — при гипотезе «терминал на МСК» отметка пропадает. Точка, скорее всего, работает днём, а ночь — артефакт настройки терминала;
- «остаётся при любом времени» — ночь остаётся и при сдвиге. Повод смотреть точку;
- «регион в московском поясе» — сдвиг 0, гипотезы совпадают, объяснить ночь московским временем нельзя;
- «часовой пояс региона неизвестен» — региона нет в словаре.

Пример. Точка в Кемерово, 1 000 операций: 750 записаны с 2 до 6 часов, остальные днём. Как есть — ночь 75%. Со сдвигом +4 эти 750 операций приходятся на 6–10 утра по местному, ночь — около 4%. Вывод — «объясняется московским временем терминала».

Как читать вывод: таблица «вывод × типичность ночи для MCC» — сколько ночных точек объясняются московским временем; ниже 30 ночных точек с поясом, долей как есть и при московском времени.

Ограничение: время в факте сейчас сдвинуто на 3 часа относительно источника (разбирается отдельно); проверка считает от времени в таблице как есть.

### Ячейка 13. Выгрузка в Excel

- `format_sheet` — фильтр по столбцам, закреплённая первая строка, ширина столбцов.
- `save_book` — пишет листы в xlsx; если на сервере нет библиотеки для xlsx — в csv.
- `norms` — норма каждой группы: доли чеков по 18 корзинам, доли по 24 часам, медиана `cv_month`. Нужна, чтобы показать, с чем сравнивали точку.
- `card` — карточка точки: ИНН, регион с названием, MCC с названием, текущий MCC, смена MCC, расчётный размер точки, ЗО клиента (`зо_клиента` — ДМ, ДМСБ, ДКБ, ДРПА, Не подлежит сегментации, нет ЗО; берётся из `ssp_ocrm` в `pt_client` по ИНН, в профиле `06` её нет), типичный месяц, оборот, операции. На листе `подозрительные` после карточки — итог проверок и столбцы проверки ночи по московскому времени (`часовой_пояс`, `ночь_доля_если_мск`, `ночь_если_мск`, `ночь_вывод`).
- `suspicious` — точки с 2 флагами и больше хотя бы в одном разрезе или с ночью, с карточкой слева. Сортировка: сначала нетипичная ночь, затем по числу разрезов с флагами.
- Файл `te_outlet_tests_<период>.xlsx`: листы `подозрительные`, `все_проверки`, `норма_групп`.

### Ячейка 15. Широкая таблица точек

Один запрос собирает профиль точки с названием, адресом, филиалом, числом договоров и терминалов, городами, первой и последней операцией; второй — операции и оборот по месяцам. Месяцы разворачиваются в столбцы `оборот_2026-03`, `операций_2026-03`. Добавляются названия кодов, место точки по обороту среди всех и внутри MCC, итог проверок. Файл `te_outlets_<период>.xlsx`, лист `точки`.

### Вопросы, которые могут задать

**Почему без p-значений?** На тысячах операций любое мелкое отличие «значимо», p почти у всех крошечное. Решает сила отличия: разрыв долей чеков от 0,5 при 30 операциях и больше значим и без отдельной проверки.

**Почему сравнение с медианой группы, а не со средним?** Несколько точек с экстремальным разбросом сдвинули бы среднее, и все остальные выглядели бы «ровными». Медиана — типичная точка группы.

**Почему убрали проверку ровности чеков?** Ровные чеки бывают и у честных точек: в пельменной 90% чеков по 399 ₽, потому что все берут одно и то же. Её разброс оказывается втрое меньше, чем у фастфуда в целом, и проверка давала ложную тревогу. Подозрительна не ровность сама по себе, а ровность вместе с крупным чеком; к этому можно вернуться отдельной проверкой. Поле `cv_amount` осталось в профиле для просмотра.

**Чем «история» отличается от «всплеска»?** Всплеск сравнивает неровность точки по всему году с похожими точками: точка, у которой месяцы скачут сильнее, чем у группы. История сравнивает последний месяц с прошлыми месяцами самой точки: точка годами работала ровно, а в последнем месяце оборот вырос в разы.

**Почему в истории только рост?** Схема обнала даёт резкий рост оборота. Резкое падение чаще значит, что точка закрывается или сезон закончился.

**Что значит z = 3?** Оборот последнего месяца выше среднего прошлых на три обычных колебания. Пример: точка делает 500 тыс. ± 50 тыс. в месяц; z = 3 — это 650 тыс., z = 10 — 1 млн. У очень ровной точки даже умеренный рост даёт высокий z, поэтому флаг истории — повод посмотреть, а не вывод.

**Почему всплеск и история только при 6 месяцах работы?** По двум-трём месяцам разброс зависит от случайности; кроме того, у новой точки первый месяц почти всегда неполный.

**Почему одна точка может попасть в несколько разрезов?** Каждый разрез — отдельное сравнение. Выбивается во всех трёх — сильнее повод посмотреть.

**Почему убрали ОКВЭД?** ОКВЭД — признак клиента, а не точки: у всех точек сети он одинаковый и часто не совпадает с тем, что точка реально продаёт. MCC точки ближе к её фактической работе.

**Флаг — это фрод?** Нет. Флаг — повод посмотреть точку. Законная точка необычного формата тоже может выбиться.
