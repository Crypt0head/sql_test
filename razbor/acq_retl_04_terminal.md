# 4. acq_retl_04_terminal — терминалы

Общие обозначения (`with imp`, `execute`, `fetch`, псевдонимы таблиц, `join`) — в файле `acq_retl_00_general`.

## Зачем

Собирает таблицу `sandbox_ai.tmp_shestopalov_pt_terminal`: одна строка — один терминал, через который были операции. Для каждого терминала — модель устройства и даты установки и снятия: по ним можно смотреть операции в разрезе устройств и видеть, что терминал работал после даты снятия.

Источники: справочник терминалов `ods_alpha.scd1_pos_terminals` (даты) и справочник устройств `dwh.bmrt_bm_det_device` (модель).

## Ячейка 3. Сборка таблицы

```python
with imp:
    imp.execute("drop table if exists sandbox_ai.tmp_shestopalov_pt_terminal")
    imp.execute("""
create table sandbox_ai.tmp_shestopalov_pt_terminal as
```

- `with imp:` — открываем соединение.
- `imp.execute("drop table if exists ...")` — удаляем прошлую версию таблицы терминалов.
- `create table sandbox_ai.tmp_shestopalov_pt_terminal as` — создаём таблицу из результата запроса ниже.

### Подзапрос `terminal` — последняя запись терминала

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

### Подзапрос `device` — справочник устройств с очищенными номерами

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

### Подзапросы `by_id` и `by_code` — одна модель на номер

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

### Итоговая выборка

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

## Ячейка 4. Проверка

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

## Вопросы, которые могут задать

**Зачем чистить номера?** Справочник терминалов и справочник устройств ведут разные системы: где-то номер с ведущими нулями, где-то с пробелом или в нижнем регистре. Без очистки часть терминалов осталась бы без модели.

**Почему два способа поиска модели?** В справочнике устройств номер терминала может лежать в `id_device` или в `code_device`. Сначала ищем по первому, недостающее добираем по второму.

**Что будет с терминалом, которого нет в справочнике терминалов?** Его не будет в этой таблице, а у его операций в витрине поля терминала останутся пустыми. Сами операции не теряются: в `05` терминал присоединяется через `left join`.
