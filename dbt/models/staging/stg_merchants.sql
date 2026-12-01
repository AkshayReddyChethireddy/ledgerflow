select
    merchant_id,
    merchant_name,
    category,
    state,
    cast(onboarded_on as date) as onboarded_on
from read_csv_auto('{{ var("data_dir") }}/reference/merchants.csv', header = true)
