# Шапки тетрадок acq_retl_01–06

Каждый блок между линиями — содержимое первой markdown-ячейки тетрадки. Скопируйте блок целиком и вставьте в ячейку с типом Markdown.


---

<!-- acq_retl_01_trx -->

# 1. Операции

Таблица `sandbox_ai.tmp_shestopalov_pt_trx`, одна строка — одна операция.

<table align="left">
<tr><th style="text-align:left">Поле</th><th style="text-align:left">Что означает</th></tr>
<tr><td style="text-align:left"><code>inn</code></td><td style="text-align:left">ИНН клиента по договору эквайринга операции</td></tr>
<tr><td style="text-align:left"><code>retl_id</code></td><td style="text-align:left">Номер торговой точки</td></tr>
<tr><td style="text-align:left"><code>id_pos_terminal</code></td><td style="text-align:left">Номер терминала</td></tr>
<tr><td style="text-align:left"><code>n_agr</code></td><td style="text-align:left">Номер договора эквайринга</td></tr>
<tr><td style="text-align:left"><code>transaction_id</code></td><td style="text-align:left">Номер операции</td></tr>
<tr><td style="text-align:left"><code>date_t</code></td><td style="text-align:left">Дата и время операции</td></tr>
<tr><td style="text-align:left"><code>sum_t</code></td><td style="text-align:left">Сумма операции</td></tr>
<tr><td style="text-align:left"><code>status</code></td><td style="text-align:left">Статус операции, <code>R</code> — отказ</td></tr>
<tr><td style="text-align:left"><code>mcc_check</code></td><td style="text-align:left">MCC в чеке операции</td></tr>
<tr><td style="text-align:left"><code>card_bin</code></td><td style="text-align:left">BIN карты покупателя</td></tr>
<tr><td style="text-align:left"><code>mrc_city</code></td><td style="text-align:left">Город точки из операции</td></tr>
</table>


---

<!-- acq_retl_02_outlet -->

# 2. Торговая точка

Таблица `sandbox_ai.tmp_shestopalov_pt_outlet`, одна строка — одна торговая точка.

<table align="left">
<tr><th style="text-align:left">Поле</th><th style="text-align:left">Что означает</th></tr>
<tr><td style="text-align:left"><code>retl_id</code></td><td style="text-align:left">Номер торговой точки</td></tr>
<tr><td style="text-align:left"><code>inn</code></td><td style="text-align:left">ИНН клиента по договору операций</td></tr>
<tr><td style="text-align:left"><code>owner_inn</code></td><td style="text-align:left">ИНН владельца точки по справочнику точек</td></tr>
<tr><td style="text-align:left"><code>owner_match</code></td><td style="text-align:left">1 — владелец по справочнику совпадает с клиентом договора</td></tr>
<tr><td style="text-align:left"><code>mcc_period</code></td><td style="text-align:left">Самый частый MCC в успешных чеках за период; по нему точка попадает в группу</td></tr>
<tr><td style="text-align:left"><code>mcc_outlet</code></td><td style="text-align:left">Текущий MCC точки в справочнике</td></tr>
<tr><td style="text-align:left"><code>mcc_cnt_period</code></td><td style="text-align:left">Сколько разных MCC было в успешных чеках за период</td></tr>
<tr><td style="text-align:left"><code>mcc_trx_period</code></td><td style="text-align:left">Все MCC из успешных чеков: число операций и даты первого и последнего чека</td></tr>
<tr><td style="text-align:left"><code>mcc_changed</code></td><td style="text-align:left">1 — точке меняли MCC: в чеках больше одного кода или код не равен текущему</td></tr>
<tr><td style="text-align:left"><code>mcc_profile</code></td><td style="text-align:left">Профиль точки из справочника</td></tr>
<tr><td style="text-align:left"><code>outlet_name</code></td><td style="text-align:left">Название точки</td></tr>
<tr><td style="text-align:left"><code>outlet_address</code></td><td style="text-align:left">Адрес точки</td></tr>
<tr><td style="text-align:left"><code>region_outlet</code></td><td style="text-align:left">Регион точки, первые 2 цифры ОКАТО</td></tr>
<tr><td style="text-align:left"><code>trx_cnt</code></td><td style="text-align:left">Число операций точки, включая отказы</td></tr>
<tr><td style="text-align:left"><code>first_trx</code></td><td style="text-align:left">Первая операция точки за период</td></tr>
<tr><td style="text-align:left"><code>last_trx</code></td><td style="text-align:left">Последняя операция точки за период</td></tr>
</table>


---

<!-- acq_retl_03_client -->

# 3. Клиент

Таблица `sandbox_ai.tmp_shestopalov_pt_client`, одна строка — один ИНН.

<table align="left">
<tr><th style="text-align:left">Поле</th><th style="text-align:left">Что означает</th></tr>
<tr><td style="text-align:left"><code>inn</code></td><td style="text-align:left">ИНН клиента</td></tr>
<tr><td style="text-align:left"><code>okved</code></td><td style="text-align:left">Основной ОКВЭД (ЦФТ)</td></tr>
<tr><td style="text-align:left"><code>okopf</code></td><td style="text-align:left">Форма собственности: ИП, ООО, АО… (ЦФТ)</td></tr>
<tr><td style="text-align:left"><code>region</code></td><td style="text-align:left">Регион регистрации клиента, первые 2 цифры ОКАТО (ЦФТ)</td></tr>
<tr><td style="text-align:left"><code>filial</code></td><td style="text-align:left">Филиал банка, который ведёт договор (ЦФТ)</td></tr>
<tr><td style="text-align:left"><code>ogrn</code></td><td style="text-align:left">ОГРН (ЦФТ)</td></tr>
<tr><td style="text-align:left"><code>jur_address</code></td><td style="text-align:left">Юридический адрес</td></tr>
<tr><td style="text-align:left"><code>ssp_ocrm</code></td><td style="text-align:left">Зона ответственности по OCRM: ДМ, ДМСБ, ДКБ, ДРПА</td></tr>
<tr><td style="text-align:left"><code>business_size</code></td><td style="text-align:left">Размер бизнеса по зоне ответственности: Мелкий, Средний, Крупный, нет ЗО</td></tr>
<tr><td style="text-align:left"><code>date_acquiring</code></td><td style="text-align:left">Дата начала самого раннего договора эквайринга клиента</td></tr>
<tr><td style="text-align:left"><code>date_agr_current</code></td><td style="text-align:left">Дата начала самого раннего договора, по которому были операции в периоде</td></tr>
</table>


---

<!-- acq_retl_04_terminal -->

# 4. Терминал

Таблица `sandbox_ai.tmp_shestopalov_pt_terminal`, одна строка — один терминал.

<table align="left">
<tr><th style="text-align:left">Поле</th><th style="text-align:left">Что означает</th></tr>
<tr><td style="text-align:left"><code>id_pos_terminal</code></td><td style="text-align:left">Номер терминала</td></tr>
<tr><td style="text-align:left"><code>version</code></td><td style="text-align:left">Модель устройства</td></tr>
<tr><td style="text-align:left"><code>date_on</code></td><td style="text-align:left">Дата установки терминала (последняя установка)</td></tr>
<tr><td style="text-align:left"><code>date_off</code></td><td style="text-align:left">Дата снятия терминала, пусто — работает</td></tr>
</table>


---

<!-- acq_retl_05_mart -->

# 5. Витрина

Таблица `sandbox_ai.tmp_shestopalov_pt_mart`, одна строка — одна операция с атрибутами точки, клиента и терминала.

<table align="left">
<tr><th style="text-align:left">Поле</th><th style="text-align:left">Что означает</th></tr>
<tr><td style="text-align:left"><code>inn</code>, <code>retl_id</code>, <code>id_pos_terminal</code>, <code>n_agr</code>, <code>transaction_id</code></td><td style="text-align:left">ИНН клиента, точка, терминал, договор, номер операции</td></tr>
<tr><td style="text-align:left"><code>date_t</code>, <code>sum_t</code>, <code>status</code></td><td style="text-align:left">Дата и время, сумма, статус операции (<code>R</code> — отказ)</td></tr>
<tr><td style="text-align:left"><code>mcc_check</code></td><td style="text-align:left">MCC в чеке операции</td></tr>
<tr><td style="text-align:left"><code>mcc_period</code></td><td style="text-align:left">MCC точки за период, по нему группа</td></tr>
<tr><td style="text-align:left"><code>mcc_outlet</code></td><td style="text-align:left">Текущий MCC точки в справочнике</td></tr>
<tr><td style="text-align:left"><code>mcc_mismatch</code></td><td style="text-align:left">1 — MCC в чеке не равен текущему MCC точки</td></tr>
<tr><td style="text-align:left"><code>card_bin</code>, <code>mrc_city</code></td><td style="text-align:left">BIN карты, город точки из операции</td></tr>
<tr><td style="text-align:left"><code>outlet_name</code>, <code>outlet_address</code>, <code>mcc_profile</code></td><td style="text-align:left">Название, адрес, профиль точки</td></tr>
<tr><td style="text-align:left"><code>owner_inn</code>, <code>owner_match</code></td><td style="text-align:left">ИНН владельца точки, совпадение с клиентом договора</td></tr>
<tr><td style="text-align:left"><code>mcc_changed</code></td><td style="text-align:left">1 — точке меняли MCC</td></tr>
<tr><td style="text-align:left"><code>region_outlet</code></td><td style="text-align:left">Регион точки</td></tr>
<tr><td style="text-align:left"><code>okved</code>, <code>okopf</code>, <code>region</code>, <code>filial</code>, <code>ogrn</code>, <code>jur_address</code></td><td style="text-align:left">Атрибуты клиента: ОКВЭД, форма, регион регистрации, филиал, ОГРН, юридический адрес</td></tr>
<tr><td style="text-align:left"><code>ssp_ocrm</code>, <code>business_size</code></td><td style="text-align:left">Зона ответственности и размер бизнеса</td></tr>
<tr><td style="text-align:left"><code>date_acquiring</code>, <code>date_agr_current</code></td><td style="text-align:left">Первый договор эквайринга клиента, первый договор из операций</td></tr>
<tr><td style="text-align:left"><code>version</code>, <code>date_on</code>, <code>date_off</code></td><td style="text-align:left">Модель терминала, даты установки и снятия</td></tr>
</table>


---

<!-- acq_retl_06_profile -->

# 6. Профиль точки

Таблица `sandbox_ai.tmp_shestopalov_pt_profile`, одна строка — одна торговая точка за весь период.

<table align="left">
<tr><th style="text-align:left">Поле</th><th style="text-align:left">Что означает</th></tr>
<tr><td style="text-align:left"><code>retl_id</code></td><td style="text-align:left">Номер торговой точки</td></tr>
<tr><td style="text-align:left"><code>inn</code></td><td style="text-align:left">ИНН клиента</td></tr>
<tr><td style="text-align:left"><code>tx_count</code></td><td style="text-align:left">Число операций, включая отказы</td></tr>
<tr><td style="text-align:left"><code>turnover</code></td><td style="text-align:left">Сумма операций</td></tr>
<tr><td style="text-align:left"><code>avg_amount</code></td><td style="text-align:left">Средняя сумма операции</td></tr>
<tr><td style="text-align:left"><code>min_amount</code></td><td style="text-align:left">Минимальная сумма операции</td></tr>
<tr><td style="text-align:left"><code>max_amount</code></td><td style="text-align:left">Максимальная сумма операции</td></tr>
<tr><td style="text-align:left"><code>median_amount</code></td><td style="text-align:left">Медианная сумма операции</td></tr>
<tr><td style="text-align:left"><code>std_amount</code></td><td style="text-align:left">Стандартное отклонение сумм</td></tr>
<tr><td style="text-align:left"><code>var_amount</code></td><td style="text-align:left">Дисперсия сумм</td></tr>
<tr><td style="text-align:left"><code>avg_interval</code></td><td style="text-align:left">Средний интервал между операциями, секунд</td></tr>
<tr><td style="text-align:left"><code>median_interval</code></td><td style="text-align:left">Медианный интервал между операциями, секунд</td></tr>
<tr><td style="text-align:left"><code>success_rate</code></td><td style="text-align:left">Доля успешных операций</td></tr>
<tr><td style="text-align:left"><code>active_days</code></td><td style="text-align:left">Число дней с операциями</td></tr>
<tr><td style="text-align:left"><code>unique_bins</code></td><td style="text-align:left">Число разных BIN карт</td></tr>
<tr><td style="text-align:left"><code>mcc_mismatch_share</code></td><td style="text-align:left">Доля операций, где MCC в чеке не равен текущему MCC точки</td></tr>
<tr><td style="text-align:left"><code>cv_amount</code></td><td style="text-align:left">Разброс чеков: стандартное отклонение / средний чек, только успешные</td></tr>
<tr><td style="text-align:left"><code>median_month_turnover</code></td><td style="text-align:left">Медианный месячный оборот по месяцам с успешными операциями</td></tr>
<tr><td style="text-align:left"><code>active_months</code></td><td style="text-align:left">Число месяцев с успешными операциями</td></tr>
<tr><td style="text-align:left"><code>cv_month</code></td><td style="text-align:left">Разброс месячного оборота: стандартное отклонение / средний месяц</td></tr>
<tr><td style="text-align:left"><code>outlet_size</code></td><td style="text-align:left">Расчётный размер точки по её медианному месячному обороту: внутри своего MCC доли Микро / Малый + Средний / ДКБ равны долям ЗО Мелкий / Средний / Крупный среди точек этого MCC</td></tr>
<tr><td style="text-align:left"><code>mcc_trx_codes</code></td><td style="text-align:left">Все MCC из чеков точки</td></tr>
<tr><td style="text-align:left"><code>mcc_code</code></td><td style="text-align:left">MCC точки для групп: самый частый в успешных чеках</td></tr>
<tr><td style="text-align:left"><code>mcc_outlet</code></td><td style="text-align:left">Текущий MCC точки в справочнике</td></tr>
<tr><td style="text-align:left"><code>mcc_changed</code></td><td style="text-align:left">1 — точке меняли MCC</td></tr>
<tr><td style="text-align:left"><code>region</code></td><td style="text-align:left">Регион точки (ОКАТО)</td></tr>
<tr><td style="text-align:left"><code>region_group</code></td><td style="text-align:left">04 Красноярский край, 45 Москва, остальные — «прочие»</td></tr>
<tr><td style="text-align:left"><code>region_client</code></td><td style="text-align:left">Регион регистрации клиента</td></tr>
<tr><td style="text-align:left"><code>business_size</code></td><td style="text-align:left">ЗО клиента словами для расчёта размера: ДМ = Мелкий, ДМСБ = Средний, ДКБ = Крупный, остальное — нет ЗО; одинаковая у всех точек клиента</td></tr>
<tr><td style="text-align:left"><code>okved</code></td><td style="text-align:left">ОКВЭД клиента</td></tr>
<tr><td style="text-align:left"><code>okved_class</code></td><td style="text-align:left">Первые 2 цифры ОКВЭД</td></tr>
<tr><td style="text-align:left"><code>okopf</code></td><td style="text-align:left">Форма собственности</td></tr>
<tr><td style="text-align:left"><code>date_acquiring</code></td><td style="text-align:left">Дата первого договора эквайринга клиента</td></tr>
<tr><td style="text-align:left"><code>slice_mcc_region</code></td><td style="text-align:left">Группа для сравнения: MCC + группа региона</td></tr>
<tr><td style="text-align:left"><code>slice_mcc_size</code></td><td style="text-align:left">Группа для сравнения: MCC + расчётный размер точки (<code>outlet_size</code>) через вертикальную черту</td></tr>
</table>


---

<!-- acq_retl_07_outlet_tests -->

# 7. Точка против своей группы

Результат — лист `все_проверки` в `te_outlet_tests_<период>.xlsx`, одна строка — точка в одной группе сравнения.

<table align="left">
<tr><th style="text-align:left">Поле</th><th style="text-align:left">Что означает</th></tr>
<tr><td style="text-align:left"><code>разрез</code></td><td style="text-align:left">MCC, MCC + регион или MCC + размер точки</td></tr>
<tr><td style="text-align:left"><code>группа</code>, <code>группа_название</code></td><td style="text-align:left">Группа точки в этом разрезе: код и название</td></tr>
<tr><td style="text-align:left"><code>точек_в_группе</code>, <code>точек_в_норме</code></td><td style="text-align:left">Точек в группе; по скольким точкам других клиентов собрана норма</td></tr>
<tr><td style="text-align:left"><code>операций</code></td><td style="text-align:left">Успешных операций точки</td></tr>
<tr><td style="text-align:left"><code>ks_d</code></td><td style="text-align:left">Самый большой разрыв долей чеков по суммам между точкой и нормой, от 0 до 1</td></tr>
<tr><td style="text-align:left"><code>чек_к_группе</code></td><td style="text-align:left">Медианный чек точки к медиане группы</td></tr>
<tr><td style="text-align:left"><code>разброс_месяцев_к_группе</code></td><td style="text-align:left">Разброс месячного оборота точки (<code>cv_month</code>) к медиане группы</td></tr>
<tr><td style="text-align:left"><code>z_месяца</code></td><td style="text-align:left">Оборот последнего месяца против прошлых месяцев точки: на сколько стандартных отклонений выше среднего</td></tr>
<tr><td style="text-align:left"><code>последний_месяц</code>, <code>среднее_прошлых</code></td><td style="text-align:left">Оборот последнего месяца периода и средний оборот прошлых месяцев точки</td></tr>
<tr><td style="text-align:left"><code>ночь_доля</code>, <code>ночь_доля_группы</code></td><td style="text-align:left">Доля операций с 0 до 6 часов у точки и в группе</td></tr>
<tr><td style="text-align:left"><code>флаг_чеки</code>, <code>флаг_всплеск</code>, <code>флаг_история</code></td><td style="text-align:left">1 — проверка сработала</td></tr>
<tr><td style="text-align:left"><code>флагов</code></td><td style="text-align:left">Сколько из трёх проверок сработало, 0–3</td></tr>
<tr><td style="text-align:left"><code>ночь</code></td><td style="text-align:left">1 — ночью от 10% операций и минимум втрое больше группы</td></tr>
<tr><td style="text-align:left"><code>пик_месяц</code>, <code>пик_оборот</code>, <code>обычный_месяц</code></td><td style="text-align:left">Месяц с наибольшим оборотом, его оборот и медианный месяц точки</td></tr>
<tr><td style="text-align:left"><code>что_выбивается</code></td><td style="text-align:left">Сработавшие проверки словами</td></tr>
<tr><td style="text-align:left"><code>зо_клиента</code></td><td style="text-align:left">Листы <code>подозрительные</code> и <code>точки</code>: ЗО клиента из OCRM — ДМ, ДМСБ, ДКБ, ДРПА, Не подлежит сегментации, нет ЗО</td></tr>
<tr><td style="text-align:left"><code>часовой_пояс</code></td><td style="text-align:left">Лист <code>подозрительные</code>: часовой пояс региона точки относительно Москвы, например МСК+4</td></tr>
<tr><td style="text-align:left"><code>ночь_доля_если_мск</code>, <code>ночь_если_мск</code></td><td style="text-align:left">Лист <code>подозрительные</code>: ночная доля и отметка «ночь», если терминал точки работает по московскому времени</td></tr>
<tr><td style="text-align:left"><code>ночь_вывод</code></td><td style="text-align:left">Лист <code>подозрительные</code>: объясняется ли ночь московским временем терминала</td></tr>
<tr><td style="text-align:left"><code>ночь_мин</code></td><td style="text-align:left">Меньшая из ночных долей: как есть и если терминал на московском времени</td></tr>
<tr><td style="text-align:left"><code>месяцев_учтено</code>, <code>ночь_месяцев</code></td><td style="text-align:left">Для кандидатов в уверенную ночь: сколько месяцев от 30 операций учтено и в скольких из них ночью от 10% операций</td></tr>
<tr><td style="text-align:left"><code>ночь_по_месяцам</code></td><td style="text-align:left">Ночная доля по месяцам строкой (меньшая из местного и московского времени)</td></tr>
<tr><td style="text-align:left"><code>ночь_постоянная</code></td><td style="text-align:left">1 — продуктовая точка, ночь в 75% месяцев и больше: формат 24 часа, снята из уверенной ночи; отдельный лист <code>ночь_постоянная</code></td></tr>
<tr><td style="text-align:left"><code>ночь_уверенно</code></td><td style="text-align:left">1 — ночь нетипична для MCC, держится при любом времени, не меньше 20% операций и не постоянная ночь продуктовой точки; отдельный лист <code>ночь_уверенно</code></td></tr>
</table>
