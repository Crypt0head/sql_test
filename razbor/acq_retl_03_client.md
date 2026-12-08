# 3. acq_retl_03_client — клиенты

Общие обозначения (`with imp`, `execute`, `fetch`, псевдонимы таблиц, `join`) — в файле `acq_retl_00_general`.

## Зачем

Собирает таблицу `sandbox_ai.tmp_shestopalov_pt_client`: одна строка — один ИНН из операций. Здесь атрибуты клиента: ОКВЭД, форма собственности, регион регистрации, филиал, ОГРН, юридический адрес, зона ответственности и размер бизнеса, дата подключения к эквайрингу. Точки одного клиента получат в витрине одинаковые атрибуты клиента.

Источники:

- ЦФТ (схема `ods`) — ОКВЭД, форма, регион, филиал, ОГРН: от договора к карточке клиента и справочникам.
- OCRM (`ocrm_ul.s_org_ext`) — зона ответственности, по ней размер бизнеса.
- `ods_alpha.scd1_companies` — юридический адрес.
- `ods_alpha.scd1_agreements` — даты договоров эквайринга.

## Ячейка 3. Сборка таблицы

```python
with imp:
    imp.execute("drop table if exists sandbox_ai.tmp_shestopalov_pt_client")
    imp.execute("""
create table sandbox_ai.tmp_shestopalov_pt_client as
```

- `with imp:` — открываем соединение.
- `imp.execute("drop table if exists ...")` — удаляем прошлую версию таблицы клиентов.
- `create table sandbox_ai.tmp_shestopalov_pt_client as` — создаём таблицу из результата запроса ниже.

### Подзапрос `agr` — договоры клиентов из операций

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

### Подзапрос `cft` — атрибуты клиента в ЦФТ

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

### Подзапрос `ocrm` — последняя запись клиента в OCRM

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

### Подзапрос `zo` — зона ответственности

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

### Подзапрос `first_sa` — дата подключения к эквайрингу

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

### Итоговая выборка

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

## Ячейка 4. Проверка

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

## Вопросы, которые могут задать

**В чём разница между `02` и `03`?** `02` — атрибуты точки: MCC, адрес, регион точки. `03` — атрибуты клиента-юрлица: ОКВЭД, размер, регион регистрации. У клиента может быть несколько точек; атрибуты клиента у них общие.

**Почему регион есть и в `02`, и в `03`?** Регион точки — где она стоит. Регион клиента — где он зарегистрирован. У сети из другого региона они расходятся; для сравнения точек, например по ночным операциям, важен регион точки.

**Почему нет даты прихода клиента в банк?** Пробовали брать самую раннюю карточку клиента в OCRM, но у 1217 клиентов она создана 23.06.2016 (первичная загрузка OCRM), ещё у ~390 — 14–24.01.2025 (тоже массовая загрузка): это даты загрузки, а не прихода в банк. Надёжный источник уточняется у коллег; пока поле не добавлено.

**Почему ОКВЭД одинаковый у всех точек клиента?** ОКВЭД — атрибут юрлица, а не точки. Поэтому для группы точки основной признак — MCC, у каждой точки свой.
