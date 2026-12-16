# Источник данных

| Поле | Значение |
|---|---|
| Набор | Our World in Data: OWID Energy |
| Страница | https://github.com/owid/energy-data |
| Файл | `https://raw.githubusercontent.com/owid/energy-data/master/owid-energy-data.csv` |
| Условия использования | Creative Commons BY (CC BY): данные доступны для использования с указанием источника |
| Способ сбора | Агрегация OWID из различных источников (например, Ember, Energy Institute, EIA) |
| Способ загрузки в проект | DAG Airflow `ingest_raw` сохраняет файл без изменений в `s3://raw/owid_energy/ingested_on=<дата>/owid-energy-data.csv` |
| Логическая дата загрузки | 2026-10-02 |

Единица наблюдения: одна территория (страна или агрегат) в одном году, ключ `country + year`. Набор является состоянием данных OWID на момент загрузки, а не историей их изменений. В `raw` лежит исходный файл целиком; решения о качестве, периоде и периметре принимаются в `staging` и `mart`.

## Справочник европейских стран

`data/source/european_countries.csv` - небольшой справочник проекта (39 стран, поля `iso_code` и `country_name`, список `europe_iso3` из `notebooks/profile_quality.ipynb`). Он используется только как периметр витрины. DAG `ingest_european_countries` сохраняет его без изменений в `s3://raw/european_countries/ingested_on=<дата>/european_countries.csv`.
