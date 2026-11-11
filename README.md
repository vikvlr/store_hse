# store_hse

Аналитический слой интернет-магазина в Greenplum на dbt.

Данные: PostgreSQL (OLTP, база shop) -> loader -> Greenplum, база dwh, схема raw -> dbt:

| Слой | Схема | Материализация | Модели |
|---|---|---|---|
| staging | `analytics_staging` | view | `stg_shop__customers`, `stg_shop__orders`, `stg_shop__order_items`, `stg_shop__payments`, `stg_shop__products`, `stg_shop__product_categories` |
| intermediate | `analytics_intermediate` | view | `int_orders_with_payments`, `int_product_categories`, `int_order_items_with_orders`, `int_customer_orders` |
| marts | `analytics_marts` | table, `fct_order_items` — incremental | `fct_orders`, `fct_order_items`, `dim_customers`, `dim_products`, `dim_dates` |

## Модель данных

Подтверждённая покупка — заказ со статусом paid и хотя бы одной успешной оплатой (возврат оплатой не считается). Тестовые заказы в витрины не попадают.

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_id"
    dim_customers ||--o{ fct_order_items : "customer_id"
    dim_dates ||--o{ fct_orders : "order_date = date_day"
    dim_dates ||--o{ fct_order_items : "order_date = date_day"
    dim_products ||--o{ fct_order_items : "product_id"
    fct_orders ||--|{ fct_order_items : "order_id"

    fct_orders {
        int order_id PK
        int customer_id FK
        date order_date FK
        timestamp ordered_at
        text order_status
        numeric order_amount
        int items_count
        numeric paid_amount
        numeric refunded_amount
        numeric net_paid_amount
        int successful_payments_count
        timestamp first_paid_at
        boolean is_confirmed
    }
    fct_order_items {
        text order_item_id PK
        int order_id FK
        int product_id FK
        int customer_id FK
        date order_date FK
        text order_status
        boolean is_confirmed
        int quantity
        numeric unit_price
        numeric discount_amount
        numeric line_amount
    }
    dim_customers {
        int customer_id PK
        timestamp registered_at
        date registration_date
        text city
        text acquisition_channel
        int first_confirmed_order_id
        timestamp first_confirmed_at
        int confirmed_orders_count
        numeric confirmed_revenue
        boolean is_buyer
    }
    dim_products {
        int product_id PK
        text product_name
        text brand
        int category_id
        text category_name
        text parent_category_name
        text root_category_name
    }
    dim_dates {
        date date_day PK
        int year
        int quarter
        int month
        int day_of_week
        boolean is_weekend
    }
```

### Витрины

| Витрина | Одна строка | Бизнес-вопрос |
|---|---|---|
| `fct_orders` | Заказ (без тестовых) | Число подтверждённых покупок и выручка по месяцам, средний чек по городам и каналам привлечения. |
| `fct_order_items` | Товар в заказе (без тестовых) | Выручка по категориям и брендам, какие бренды чаще возвращают. |
| `dim_customers` | Клиент (включая не купивших) | Доля покупателей по каналам привлечения и городам, первая покупка, число покупок и выручка клиента. |
| `dim_products` | Товар | Срезы по товару, бренду, категории, родительской категории и верхнему уровню (Electronics или Home). |
| `dim_dates` | День от первой до последней даты заказа | Группировка по годам, кварталам, месяцам, дням недели, будни или выходные. |

### Хранение в Greenplum

| Витрина | Распределение | Почему такое распределение |
|---|---|---|
| `fct_orders` | `distributed by (order_id)`, колоночное хранение | `order_id` уникален и строки ложатся по сегментам равномерно. По `order_id` распределены `raw.orders`, `raw.order_items`, `raw.payments` и `fct_order_items`, поэтому JOIN фактов по `order_id` идёт на сегменте локально. Отчёты читают несколько мер из широкой таблицы, колоночное хранение читает с диска только их. |
| `fct_order_items` | `distributed by (order_id)`, колоночное хранение | Ключ тот же, что у `fct_orders` и `raw.order_items`: позиции заказа лежат на одном сегменте с заказом. При разных ключах JOIN с `fct_orders` потребовал бы пересылки одной из таблиц между сегментами. |
| `dim_customers` | `distributed replicated` | Маленькое измерение (40 строк), копия на каждом сегменте, JOIN с фактами без пересылки строк. |
| `dim_products` | `distributed replicated` | Маленькое измерение (13 строк), соединяется с `fct_order_items` по `product_id` без пересылки строк. |
| `dim_dates` | `distributed replicated` | Календарь в сотни строк, соединяется с обоими фактами без пересылки строк. |

### Граф зависимостей lineage

![lineage](docs/lineage.png)

## Тесты

`dbt build` завершается с `WARN=1`: тест `assert_confirmed_orders_not_overcharged` находит подтверждённый заказ 113 — при сумме заказа 200 прошло два успешных списания по 200, т.е. с клиента списали 400 - это двойное списание в источнике. Выручка считается по сумме заказа, поэтому лишние 200 в неё не попадают.

## Инкрементальная модель fct_order_items

`fct_order_items` — инкрементальная модель (`materialized='incremental'`, `unique_key='order_item_id'`, стратегия `delete+insert`). Первый запуск строит таблицу целиком. При следующих запусках берутся только позиции заказов с датой не раньше последней `order_date` в витрине: строки с теми же `order_item_id` удаляются и вставляются заново, а новые дописываются.

Такая модель пропустит изменения в источнике, которые касаются заказов с более ранней датой:
- смену статуса старого заказа (например, paid -> returned) и поздние оплаты или возвраты - `order_status` и `is_confirmed` у его позиций останутся прежними;
- исправление количества, цены, скидки в старых позициях;
- удаление позиций или заказов из источника — строки останутся в витрине;
- заказы, которые пришли с опозданием с датой раньше последней загруженной.
