# E-Commerce Data Analysis

Exploratory analysis of the public Brazilian Olist e-commerce dataset with
Python, plus an interactive Streamlit dashboard. This is an early
data-analysis project (2024), kept public as part of my learning record; my
current automation work lives in
[payment-reconciliation-demo](https://github.com/zainitholabi/payment-reconciliation-demo).

## What is inside

- **`Proyek_Analisis_Data_E_Commerce_Dataset.ipynb`** — the analysis notebook:
  data wrangling, cleaning, exploratory analysis, and visualization of
  orders, customers, products, payments, and reviews.
- **`dashboard/`** — a Streamlit app (`main.py` + `func.py`) with a date-range
  filter and views for daily orders and revenue, customer spend, order
  items, review scores, orders by state, order status, and a Brazil
  customer-distribution map.
- **`data/`** — the prepared datasets the dashboard reads
  (`semuaData.csv`, `geoLoc.csv`), derived from the public Olist dataset.

## Run the dashboard

```bash
pip install -r dashboard/requirements.txt
streamlit run dashboard/main.py
```

Run it from the repository root so the relative `data/` paths resolve.

## Tech stack

Python, pandas, matplotlib, seaborn, Streamlit, Babel.

## Author

Ahmad Zaini Tholabi — [github.com/zainitholabi](https://github.com/zainitholabi)
