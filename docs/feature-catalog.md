# Feature Catalog

## Customer Transaction Features

| Feature | Type | Description | Window |
|---------|------|-------------|--------|
| txn_count_1m | int | Transaction count | 1 minute |
| txn_count_5m | int | Transaction count | 5 minutes |
| txn_count_1h | int | Transaction count | 1 hour |
| txn_count_24h | int | Transaction count | 24 hours |
| txn_amount_sum_1h | float | Total amount | 1 hour |
| txn_amount_avg_1h | float | Average amount | 1 hour |
| txn_amount_max_1h | float | Max single transaction | 1 hour |
| seconds_since_last_txn | float | Time since last transaction | - |
| amount_zscore | float | Z-score of amount | Rolling 100 |
| unique_merchants_1h | int | Distinct merchants | 1 hour |

## Transaction Features

| Feature | Type | Description |
|---------|------|-------------|
| amount | float | Transaction amount |
| is_international | bool | Cross-border flag |
| is_high_risk_mcc | bool | High-risk merchant category |
| amount_to_avg_ratio | float | Amount / customer average |
| time_of_day_hour | int | Hour (0-23) |
| is_weekend | bool | Weekend flag |
| channel_risk_score | float | Risk by channel (0-1) |

## Merchant Features

| Feature | Type | Description | Window |
|---------|------|-------------|--------|
| txn_count_1h | int | Transactions received | 1 hour |
| txn_count_24h | int | Transactions received | 24 hours |
| unique_customers_1h | int | Unique customers | 1 hour |
| avg_amount_1h | float | Average amount | 1 hour |
| total_amount_24h | float | Total volume | 24 hours |
| chargeback_rate_7d | float | Chargeback rate | 7 days |
| decline_rate_1h | float | Decline rate | 1 hour |
| fraud_rate_30d | float | Historical fraud rate | 30 days |

## Entities

| Entity | Join Key | Description |
|--------|----------|-------------|
| customer | customer_id | Transaction initiator |
| transaction | transaction_id | Individual transaction |
| merchant | merchant_id | Payment processor |
