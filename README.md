# ДЗ по курсу «Методы обработки больших данных»

| ДЗ | Ноутбук | Что делала |
|---|---|---|
| 1 | `hw1_rdd/hw1_rdd.ipynb` | RDD: расстояния между заведениями, рейтинги Amazon, похожие фильмы MovieLens |
| 2 | `hw2_dataframe/hw2_dataframe.ipynb` | DataFrame: поездки Citi Bike за февраль 2019, карты |
| 3 | `hw3_streaming/hw3_streaming.ipynb` | Kafka + Structured Streaming: сообщения Telegram |
| 4 | `hw4_mllib/hw4_mllib.ipynb` | MLlib: рекомендации на MovieLens, small и full в одном ноутбуке |

## Данные

Все ноутбуки читают файлы из `data/`. Если файла там нет, ноутбук скачивает его сам при первом запуске.
Большие файлы в GitHub не помещаются, поэтому в репозитории их нет:

| Файл | Где взять | В Git |
|---|---|---|
| `data/places.csv` | репозиторий курса | есть |
| `data/amazon/reviews_Electronics_5.json.gz`, `meta_Electronics.json.gz` | [snap.stanford.edu](https://snap.stanford.edu/data/amazon/productGraph/categoryFiles/) | нет |
| `data/ml-latest-small/ratings.csv`, `movies.csv` | [ml-latest-small.zip](https://files.grouplens.org/datasets/movielens/ml-latest-small.zip) | есть |
| `data/ml-latest/ratings.csv`, `movies.csv` | [ml-latest.zip](https://files.grouplens.org/datasets/movielens/ml-latest.zip) | нет |
| `data/citibike/201902-citibike-tripdata_1.csv` | февраль из [2019-citibike-tripdata.zip](https://s3.amazonaws.com/tripdata/2019-citibike-tripdata.zip) | нет |
| `data/citibike/nyc_nta2010.geojson` | [NYC NTA 2010](https://services5.arcgis.com/GfwWNkhOj9bNBqoJ/arcgis/rest/services/NYC_Neighborhood_Tabulation_Areas_2010/FeatureServer/0/query?where=1%3D1&outFields=*&outSR=4326&f=geojson) | есть |
| `data/telegram/<канал>/result.json` | выгрузила из Telegram Desktop | есть |

## Запуск

Python 3.11, Java 17.

```
py -3.11 -m venv .venv
.venv\Scripts\pip install -r requirements.txt
.venv\Scripts\jupyter lab
```

На Windows нужны `winutils.exe` и `hadoop.dll` в `.tools/hadoop/bin/`. Для ДЗ 3 нужен Kafka на `localhost:9092`.

## Результаты

**ДЗ 1.** 769 заведений, 295 296 пар. Amazon: 63 001 товар, у 2 625 рейтинг ниже 3.
Больше всего на «Терминатор 2» похож «Парк юрского периода» (0,72).

**ДЗ 2.** 943 744 поездки, 770 станций. Самая популярная станция — Pershing Square North.
Медиана дистанции 1,26 км, максимум 15,3 км. Карты сохранила в `outputs/hw2/`.

**ДЗ 3.** API Telegram получить не смогла, поэтому выгрузила посты 8 каналов из условия через Telegram Desktop
(`data/telegram/`) и 30 минут проигрывала их в Kafka с теми же интервалами, что были между постами.
Топ слов: рф 18, украин 17, росс 16, вс 13. Если задать `TG_API_ID` и `TG_API_HASH`, сообщения идут напрямую через Telethon.

**ДЗ 4.** Фамилия Иванова: задание 1 — вариант 2 (Drama, Comedy, Musical), задание 2 — вариант 1
(по схожести пользователей). RMSE на тесте:

| | small | full |
|---|---|---|
| среднее | 1,050 | 1,064 |
| по схожести пользователей | 0,879 | 0,907* |
| ALS | 0,881 | 0,811 |

\* на полном наборе соседей считала по 1 % пользователей, иначе не хватает памяти.
