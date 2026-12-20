# Маршрут данных OWID Energy (европейские страны)

## Контекст анализа

### Вопрос

Как различаются средняя углеродоёмкость электроэнергии и медианная доля ВИЭ у страно-лет европейских стран с разным преобладающим источником генерации за 2000-2025 годы и как это меняется по годам? (Основной вопрос [Project Brief](project_brief.md), расчёты ЛР № 5.)

### Выбранное значение метрики

Для разбора выбрана средняя углеродоёмкость электроэнергии у страно-лет с преобладающим источником `coal` (уголь) - **642,57 г CO2/кВт·ч**. Период: 2000-2025 годы (по полю `year`, времени события нет, данные - состояние набора OWID на момент загрузки). Срез: преобладающий источник `coal`. В группу входят **220 страно-лет** 14 стран; значение углеродоёмкости заполнено у всех 220, поэтому в среднее вошли 220 значений (141 365,24 / 220).

### Исходные данные

| Что | Значение |
| --- | --- |
| Первоисточник | Our World in Data, набор OWID Energy ([репозиторий energy-data](https://github.com/owid/energy-data)) |
| Файл | `https://raw.githubusercontent.com/owid/energy-data/master/owid-energy-data.csv` |
| Способ загрузки | HTTP, DAG Airflow `ingest_raw`: `HttpSensor` проверяет источник, `load_to_raw` сохраняет файл в `raw` без изменений |
| Путь в `raw` | `s3://raw/owid_energy/ingested_on=2026-10-02/owid-energy-data.csv` |
| Справочник стран | `data/source/european_countries.csv` (39 европейских стран, список `europe_iso3` из ЛР № 3); DAG `ingest_european_countries` сохраняет его в `raw`: `s3://raw/european_countries/ingested_on=2026-10-02/european_countries.csv` |
| Содержимое | 23 377 строк, одна строка - одна территория (страна или агрегат) в одном году; ключ `country + year` |

Подробнее об источнике: [`data/raw/SOURCE.md`](../data/raw/SOURCE.md).

## Схема происхождения данных (data lineage)

```mermaid
flowchart TD
    Source["OWID Energy (HTTP) <br/> owid-energy-data.csv"]
    Reference["Репозиторий проекта <br/> european_countries.csv"]
    Raw["raw <br/> owid-energy-data.csv <br/> 23 377 строк"]
    RawRef["raw <br/> european_countries.csv <br/> 39 строк"]
    Staging["staging <br/> staging.parquet <br/> 7 636 строк"]
    Quarantine["staging (карантин) <br/> quarantine.parquet <br/> 15 741 строка"]
    Mart["mart <br/> country_years.parquet <br/> 955 строк"]
    Excluded["Вне периметра <br/> 6 681 строка (не сохраняются)"]
    Base["DuckDB (temp table) <br/> analysis_base <br/> 955 строк"]
    Overall["DuckDB (temp table) <br/> overall_metrics <br/> 1 строка"]
    BySource["DuckDB (temp table) <br/> source_metrics <br/> 5 строк"]
    BySourceYear["DuckDB (temp table) <br/> source_year_metrics <br/> 130 строк"]
    Values["DuckDB (temp table) <br/> country_year_values <br/> 955 строк"]
    Source -->|"Загрузка по HTTP без изменений"| Raw
    Reference -->|"Загрузка файла без изменений"| RawRef
    Raw -->|"Правила качества: годы 2000-2025, формат, диапазоны"| Staging
    Raw -->|"Нарушение критического правила (год вне 2000-2025)"| Quarantine
    Staging -->|"INNER JOIN по iso_code, 11 полей, преобладающий источник"| Mart
    RawRef -->|"Справочник: периметр европейских стран"| Mart
    Staging -->|"Не европейские страны и агрегаты"| Excluded
    Mart -->|"Чтение витрины, фильтр по году"| Base
    Base -->|"Агрегаты по всем страно-годам"| Overall
    Base -->|"Группировка по источнику и доля (окно)"| BySource
    Base -->|"Группировка по источнику и году"| BySourceYear
    Base -->|"Строки с двумя заполненными значениями"| Values
```

| Переход | Реализация и существующие проверки |
| --- | --- |
| источник --> `raw` | DAG `ingest_raw` в `airflow/dags/ingest_raw.py`: `HttpSensor` ждёт источник, `load_to_raw` (`src/ingestion/load_raw.py`) сохраняет файл под `ingested_on={{ ds }}`; существующий объект не перезаписывается |
| справочник --> `raw` | DAG `ingest_european_countries` в `airflow/dags/ingest_european_countries.py` (функция `src/ingestion/load_reference.py`): файл из `data/source/european_countries.csv` сохраняется в `raw` без изменений |
| `raw` --> `staging` и `quarantine` | `notebooks/profile_quality.ipynb`: правила качества и запись Parquet; результаты и баланс `23 377 = 7 636 + 15 741` в [data_quality_report.md](data_quality_report.md) |
| `staging` + справочник --> витрина | `notebooks/build_mart.ipynb`, раздел 3 «SQL-преобразование»: `INNER JOIN` по `iso_code`. Ключ справочника уникален, число строк после соединения равно подсчёту через `IN` (955); раздел 5 ноутбука (48 проверок) подтверждает схему, ключ `country + year`, баланс `7 636 = 955 + 6 681` и совпадение значений со `staging` |
| Витрина --> результаты | `notebooks/calculate_metrics.ipynb`: M03 читает витрину и создаёт `analysis_base`, M04 - общий итог, M05 - группировка по источнику и доля, M06 - источник и год и отдельные значения, M07 - 7 проверок |

| Датасет | Путь |
| --- | --- |
| `raw` | `s3://raw/owid_energy/ingested_on=2026-10-02/owid-energy-data.csv` |
| `raw` (справочник) | `s3://raw/european_countries/ingested_on=2026-10-02/european_countries.csv` |
| `staging` | `s3://staging/owid_energy/source_ingested_on=2026-10-02/staging.parquet` |
| `quarantine` | `s3://staging/owid_energy/source_ingested_on=2026-10-02/quarantine.parquet` |
| `mart` | `s3://mart/owid_energy/source_ingested_on=2026-10-02/country_years.parquet` |

Временные таблицы DuckDB (`analysis_base`, `overall_metrics`, `source_metrics`, `source_year_metrics`, `country_year_values`) существуют только во время работы ноутбука `calculate_metrics.ipynb`. Строки вне периметра в `mart` не записываются: это расчётный выход шага соединения, а не файл.

## Маршрут данных для выбранного значения метрики

От значения 642,57 г CO2/кВт·ч можно пройти через SQL и витрину до исходного датасета.

1. В `calculate_metrics.ipynb` в выводе ячейки M05 необходимо найти строку `dominant_source = coal` и столбец `avg_ci`. В той же строке `country_years_count = 220`, `countries_count = 14`, `ci_count = 220`. SQL ячейки M05 группирует строки `analysis_base` по преобладающему источнику (`GROUP BY dominant_source`) и считает `avg(carbon_intensity_elec)` - сумму значений, делённую на их число: `sum(carbon_intensity_elec) / count(carbon_intensity_elec)` = 141 365,24 / 220. Пропуск (`NULL`) функцией `avg` не учитывается и нулём не заменяется; в этой группе пропусков нет, отрицательных значений нет (они исключались бы правилом ЛР № 3). Согласованность суммы и числа значений проверена в M07 (проверки 3-5).
2. В ячейке M03 `analysis_base` создаётся запросом `SELECT * FROM country_years WHERE year BETWEEN 2000 AND 2025`, где `country_years` - представление над файлом `country_years.parquet`. Все 955 строк витрины попадают в `analysis_base`.
3. Витрина собирается в `build_mart.ipynb`, раздел 3: `INNER JOIN` `staging` со справочником по `iso_code` оставляет 955 строк. Углеродоёмкость берётся как `CAST(j.carbon_intensity_elec AS DOUBLE)`; преобладающий источник - выражением `CASE` по пяти долям: класс `coal` получает строка, где `coal_share_elec` - наибольшая доля из пяти.
4. `staging` создаётся в `profile_quality.ipynb` из `raw`: значения `carbon_intensity_elec` и долей источников переносятся без изменений; строки вне периода 2000-2025 уходят в карантин (15 741 строка), в `staging` остаётся 7 636 строк.
5. В `raw` (`owid-energy-data.csv`) значение хранится в поле `carbon_intensity_elec`, доли - в `coal_share_elec`, `gas_share_elec`, `oil_share_elec`, `nuclear_share_elec`, `renewables_share_elec`; страну и год задают `country`, `iso_code` и `year`. Пример: у Польши строки года 2000 в `raw` соответствует одна строка `country_years` с `dominant_source = coal`, так как доля угля в ней наибольшая из пяти.

### Словарь ключевых полей

| Поле витрины | Смысл, тип и единица измерения | Источник, преобразование и роль |
| --- | --- | --- |
| `carbon_intensity_elec` | Углеродоёмкость электроэнергии, `DOUBLE`, г CO2/кВт·ч | Одноимённое поле исходного набора: в `staging` переносится без изменений, в витрине - `CAST AS DOUBLE`. Значение для `avg(carbon_intensity_elec)`; пропуски в среднее не входят |
| `dominant_source` | Преобладающий источник генерации, `VARCHAR` (`coal`, `gas`, `oil`, `nuclear`, `renewables`) | Вычисляется при сборке витрины из пяти полей `*_share_elec` исходного набора: класс с наибольшей долей. Поле группировки (`GROUP BY dominant_source`) в M05 и M06; срез `coal` |
| `iso_code` | Код страны ISO 3166-1 alpha-3, `VARCHAR` | Одноимённое поле исходного набора, переносится без изменений. Ключ `INNER JOIN` со справочником: именно по нему отбираются европейские страны (у агрегатов кода нет) |
| `country` | Название страны, `VARCHAR` | Поле `country` исходного набора. Вместе с `year` образует ключ строки: одна строка - одна страна в одном году, поэтому `count(*)` в `country_years_count` считает страно-годы, а `count(DISTINCT country)` - страны |
| `year` | Год наблюдения, `BIGINT` | Поле `year` исходного набора. Определяет период (2000-2025) и вторую часть ключа |

Поле `dominant_source` и пять долей получены из одних и тех же исходных полей: `dominant_source` не хранится в источнике, а выводится из пяти долей. Полный маппинг одиннадцати полей витрины находится в [`mart.md`](mart.md), определения метрик - в [`metrics.md`](metrics.md).

## Влияние расширения списка европейских стран

Рассмотрим изменение: добавить в справочник `european_countries` Россию (`RUS`), Украину (`UKR`), Беларусь (`BLR`) и Турцию (`TUR`), которых нет в списке из ЛР № 3.

**Где возникает изменение.** На шаге справочник --> `raw` и далее на шаге `staging` + справочник --> витрина. Меняется только `data/source/european_countries.csv` (и его копия в `raw`), код SQL остаётся прежним: `INNER JOIN` по `iso_code` пропустит четыре новые страны. `raw` с данными OWID и `staging` не меняются.

**Что затронет.** Через соединение по полю `iso_code`:
- Витрина `country_years.parquet`: вместо 955 строк станет около 1 058 (+103 строки: у России, Беларуси и Турции по 26 лет, у Украины 25); число стран 37 -> 41; появятся 2 строки без углеродоёмкости с флагом `carbon_intensity_missing_flag = TRUE`, которых раньше не было.
- `analysis_base`, `overall_metrics`, `source_metrics`, `source_year_metrics` и `country_year_values`: изменятся числа строк, размеры групп (в классах `gas`, `nuclear`, `renewables` и `coal` добавятся страно-годы), средние и медианы.
- Не затронуты: `raw`, `staging`, `quarantine` и правила ЛР № 3.

**Влияние на выбранное значение.** Да, повлияет: в класс `coal` добавятся 4 страно-года (224 вместо 220, стран 16 вместо 14), и средняя углеродоёмкость класса изменится с 642,57 до примерно 641,58 г CO2/кВт·ч (оценка по локальной копии набора). Размер группы и знаменатель среднего изменятся, поэтому сравнение со старым значением потребует новой даты загрузки или нового имени справочника.

**Где изменение будет замечено.** Сборка витрины не остановится: ожидания проверок ЛР № 4 вычисляются из справочника и `staging` (число строк после соединения, помеченные строки, исключённые строки), поэтому они пересчитаются. Изменение видно в сводке `run_summary` ноутбука (1 058 строк витрины вместо 955, исключено 6 578 вместо 6 681, 41 страна) и требует обновить числа в `mart.md`, `metrics.md` и этом документе. Проверка «Коды справочника без строк в `staging`» останется равной 2 (`LIE`, `XKX`), а список этих кодов проверяется отдельно.
