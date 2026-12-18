COPY customers FROM '/data/raw/olist_customers_dataset.csv' WITH (FORMAT csv, HEADER true);
COPY sellers   FROM '/data/raw/olist_sellers_dataset.csv'   WITH (FORMAT csv, HEADER true);
COPY products  FROM '/data/raw/olist_products_dataset.csv'  WITH (FORMAT csv, HEADER true);