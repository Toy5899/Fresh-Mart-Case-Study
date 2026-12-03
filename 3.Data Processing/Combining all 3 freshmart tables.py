# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Import pandas
import pandas as pd

# Load the cleaned Transactions table
transactions = spark.table("freshmartdataset.dataset.transaction").toPandas()

# Load the cleaned Stores table
stores = spark.table("freshmartdataset.dataset.stores").toPandas()

# Load the cleaned Stockouts table
stockouts = spark.table("freshmartdataset.dataset.stockouts").toPandas()

# Check the shape of each dataset
transactions.shape, stores.shape, stockouts.shape

# COMMAND ----------

# MAGIC %md
# MAGIC INSPECTING TRANSACTION COLUMNS

# COMMAND ----------

transactions.columns.tolist()

# COMMAND ----------

# Display the Stores column names
stores.columns.tolist()

# COMMAND ----------

# Display the Stockouts column names
stockouts.columns.tolist()

# COMMAND ----------

# MAGIC %md
# MAGIC **COMBINING THE TRANSACTION TABLE WITH THE STORES TABLE USNG A LEFT JOIN**

# COMMAND ----------

# MAGIC %md
# MAGIC We will use a LEFT JOIN to connect Transactions with Stores. This preserves all 64,330 transactions and adds the relevant store information.
# MAGIC
# MAGIC Stockouts will remain a separate table because one store can have multiple stockout records, and joining them directly could duplicate transaction records.

# COMMAND ----------

# Combine Transactions with Stores using store_id
combined_data = transactions.merge(
    stores,
    on='store_id',
    how='left'
)

# Check the combined dataset size
combined_data.shape

# COMMAND ----------

#checking for unmached stores
# Count missing store names after the merge
combined_data['store_name'].isna().sum()

# means there are no transactions with missing store names. Every transaction successfully matched to a store.

# COMMAND ----------

# MAGIC %md
# MAGIC Incorporate Stockouts
# MAGIC
# MAGIC We are calculating:
# MAGIC - Total stockout incidents per store.
# MAGIC - Average stockout duration.
# MAGIC - Total hours lost to stockouts.
# MAGIC This allows us to connect stockout information without duplicating our transaction records.

# COMMAND ----------

# Summarise stockouts for each store
stockout_summary = stockouts.groupby('store_id').agg(
    total_stockouts=('stockout_id', 'count'),
    average_stockout_hours=('duration_hours', 'mean'),
    total_stockout_hours=('duration_hours', 'sum')
).reset_index()

# Display the stockout summary
stockout_summary.head()

# COMMAND ----------

# MAGIC %md
# MAGIC Merge Stockouts into our combined dataset

# COMMAND ----------

# Merge the stockout summary with our combined dataset
combined_data = combined_data.merge(
    stockout_summary,
    on='store_id',
    how='left'
)

# Check the new dataset size
combined_data.shape

# COMMAND ----------

# Check missing values in the combined dataset
combined_data.isnull().sum()

# COMMAND ----------

# MAGIC %md
# MAGIC Handle stockout missing values

# COMMAND ----------

# Replace missing stockout counts with 0
combined_data['total_stockouts'] = combined_data['total_stockouts'].fillna(0)

# Replace missing total stockout hours with 0
combined_data['total_stockout_hours'] = combined_data['total_stockout_hours'].fillna(0)

# Check the updated stockout columns
combined_data[['total_stockouts', 'average_stockout_hours', 'total_stockout_hours']].isnull().sum()

# COMMAND ----------

# MAGIC %md
# MAGIC Checking the final dataset
# MAGIC
# MAGIC

# COMMAND ----------

# Check the shape of our combined dataset
combined_data.shape

# COMMAND ----------

# Check all missing values
combined_data.isnull().sum()

# COMMAND ----------

# Check for duplicate transaction IDs
combined_data['transaction_id'].duplicated().sum()

# COMMAND ----------

# MAGIC %md
# MAGIC SAVING THE COMBINED DATASET 

# COMMAND ----------

import pandas as pd 
import numpy as np

# COMMAND ----------

# Save the combined dataset as a Spark table
combined_spark = spark.createDataFrame(combined_data)

combined_spark.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("freshmartdataset.dataset.freshmart_combined")

# Confirm the saved table
spark.table("freshmartdataset.dataset.freshmart_combined").display()

# COMMAND ----------

# MAGIC %md
# MAGIC Exploratory Data Analysis (EDA).

# COMMAND ----------

# Calculate overall sales performance

total_revenue = combined_data['basket_value_zar'].sum()

total_transactions = combined_data['transaction_id'].nunique()

average_order_value = combined_data['basket_value_zar'].mean()

total_items_sold = combined_data['num_items'].sum()

# Display the results
sales_summary = pd.DataFrame({
    'Metric': [
        'Total Revenue (ZAR)',
        'Total Transactions',
        'Average Order Value (ZAR)',
        'Total Items Sold'
    ],
    'Value': [
        total_revenue,
        total_transactions,
        average_order_value,
        total_items_sold
    ]
})

sales_summary

# COMMAND ----------

# MAGIC %md
# MAGIC Sales performance by province

# COMMAND ----------

# Group sales by province
province_sales = combined_data.groupby('province').agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_order_value=('basket_value_zar', 'mean')
).reset_index()

# Sort provinces from highest to lowest revenue
province_sales = province_sales.sort_values(
    by='total_revenue',
    ascending=False
)

province_sales

# COMMAND ----------

# MAGIC %md
# MAGIC Visualising revenue by province

# COMMAND ----------

import matplotlib.pyplot as plt

# Create a bar chart
plt.figure(figsize=(9, 5))

plt.bar(
    province_sales['province'],
    province_sales['total_revenue']
)

plt.title('Total Revenue by Province')
plt.xlabel('Province')
plt.ylabel('Revenue (ZAR)')

plt.ticklabel_format(axis='y', style='plain')
plt.xticks(rotation=0)
plt.tight_layout()

plt.show()


# COMMAND ----------

# Analyse sales performance by store
store_performance = combined_data.groupby(
    ['store_id', 'store_name', 'province']
).agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_order_value=('basket_value_zar', 'mean')
).reset_index()

# Arrange stores from highest to lowest revenue
store_performance = store_performance.sort_values(
    by='total_revenue',
    ascending=False
)

# Display the top 10 performing stores
store_performance.head(10)

# COMMAND ----------

# Select the top 10 stores
top_10_stores = store_performance.head(10).copy()

# Combine store ID and name for clear labels
top_10_stores['store_label'] = (
    top_10_stores['store_id'].astype(str)
    + ' - '
    + top_10_stores['store_name']
)

# Create the chart
plt.figure(figsize=(11, 7))

plt.barh(
    top_10_stores['store_label'],
    top_10_stores['total_revenue']
)

plt.title('Top 10 Stores by Total Revenue')
plt.xlabel('Total Revenue (ZAR)')
plt.ylabel('Store')

# Display the highest revenue store at the top
plt.gca().invert_yaxis()

plt.tight_layout()
plt.show()

# COMMAND ----------

# Analyse purchasing behaviour by loyalty membership
loyalty_analysis = combined_data.groupby('is_loyalty_member').agg(
    total_transactions=('transaction_id', 'nunique'),
    total_revenue=('basket_value_zar', 'sum'),
    average_order_value=('basket_value_zar', 'mean'),
    total_items_sold=('num_items', 'sum')
).reset_index()

# Display the results
loyalty_analysis

# COMMAND ----------

# Create a bar chart comparing customer groups
import matplotlib.pyplot as plt
plt.figure(figsize=(8, 5))

plt.bar(
    ['Non-Loyalty Customers', 'Loyalty Members'],
    [259.79, 294.12]
)

plt.title('Average Order Value: Loyalty vs Non-Loyalty')
plt.xlabel('Customer Group')
plt.ylabel('Average Order Value (ZAR)')

# Add values above each bar
plt.text(0, 265, 'R259.79', ha='center')
plt.text(1, 300, 'R294.12', ha='center')

plt.ylim(0, 350)
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Payment method analysis

# COMMAND ----------

# Analyse transactions by payment method
payment_analysis = combined_data.groupby('payment_method').agg(
    total_transactions=('transaction_id', 'nunique'),
    total_revenue=('basket_value_zar', 'sum'),
    average_order_value=('basket_value_zar', 'mean')
).reset_index()

# Sort by number of transactions
payment_analysis = payment_analysis.sort_values(
    by='total_transactions',
    ascending=False
)

payment_analysis

# COMMAND ----------

plt.figure(figsize=(8, 5))

plt.bar(
    payment_analysis['payment_method'],
    payment_analysis['total_transactions']
)

plt.title('Transactions by Payment Method')
plt.xlabel('Payment Method')
plt.ylabel('Number of Transactions')

# Add values above the bars
for i, value in enumerate(payment_analysis['total_transactions']):
    plt.text(i, value + 500, f'{value:,}', ha='center')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Stockout analysis

# COMMAND ----------

# Calculate overall stockout performance

total_stockouts = stockouts['stockout_id'].nunique()

total_stockout_hours = stockouts['duration_hours'].sum()

average_stockout_duration = stockouts['duration_hours'].mean()

# Create a summary table
stockout_overview = pd.DataFrame({
    'Metric': [
        'Total Stockout Incidents',
        'Total Stockout Hours',
        'Average Stockout Duration (Hours)'
    ],
    'Value': [
        total_stockouts,
        total_stockout_hours,
        average_stockout_duration
    ]
})

stockout_overview

# COMMAND ----------

# Analyse stockouts by store
stockout_by_store = stockouts.groupby('store_id').agg(
    total_stockouts=('stockout_id', 'count'),
    total_stockout_hours=('duration_hours', 'sum'),
    average_stockout_hours=('duration_hours', 'mean')
).reset_index()

# Sort from highest to lowest number of stockouts
stockout_by_store = stockout_by_store.sort_values(
    by='total_stockouts',
    ascending=False
)

stockout_by_store

# COMMAND ----------

import matplotlib.pyplot as plt

# Create a bar chart showing stockout incidents by store
plt.figure(figsize=(9, 5))

plt.bar(
    stockout_by_store['store_id'],
    stockout_by_store['total_stockouts']
)

plt.title('Total Stockout Incidents by Store')
plt.xlabel('Store ID')
plt.ylabel('Number of Stockout Incidents')

# Display values above each bar
for i, value in enumerate(stockout_by_store['total_stockouts']):
    plt.text(i, value + 0.3, str(value), ha='center')

plt.tight_layout()
plt.show()

# COMMAND ----------

# Convert the date column into datetime format
stockouts['date'] = pd.to_datetime(stockouts['date'], errors='coerce')

# Check the data type
stockouts['date'].dtype

# COMMAND ----------

# Extract the month from each stockout date
stockouts['month'] = stockouts['date'].dt.to_period('M').astype(str)

# Calculate stockouts and total stockout hours per month
monthly_stockouts = stockouts.groupby('month').agg(
    total_stockouts=('stockout_id', 'count'),
    total_stockout_hours=('duration_hours', 'sum')
).reset_index()

monthly_stockouts

# COMMAND ----------

stockouts.groupby('month')['duration_hours'].sum()

# COMMAND ----------

# Extract the month from the stockout date
stockouts['month'] = stockouts['date'].dt.to_period('M').astype(str)

# Calculate stockouts and total hours per month
monthly_stockouts = stockouts.groupby('month').agg(
    total_stockouts=('stockout_id', 'count'),
    total_stockout_hours=('duration_hours', 'sum')
).reset_index()

# Display the results
monthly_stockouts

# COMMAND ----------

import matplotlib.pyplot as plt

# Create a chart showing monthly stockout incidents
plt.figure(figsize=(9, 5))

plt.bar(
    monthly_stockouts['month'],
    monthly_stockouts['total_stockouts']
)

plt.title('Monthly Stockout Incidents - 2025')
plt.xlabel('Month')
plt.ylabel('Number of Stockouts')

# Add values above each bar
for i, value in enumerate(monthly_stockouts['total_stockouts']):
    plt.text(i, value + 0.5, str(value), ha='center')

plt.tight_layout()
plt.show()

# COMMAND ----------

# Analyse sales performance by store format
format_analysis = combined_data.groupby('store_format').agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_order_value=('basket_value_zar', 'mean')
).reset_index()

# Sort by highest revenue
format_analysis = format_analysis.sort_values(
    by='total_revenue',
    ascending=False
)

format_analysis

# COMMAND ----------

import matplotlib.pyplot as plt

# Create a bar chart showing revenue by store format
plt.figure(figsize=(8, 5))

plt.bar(
    format_analysis['store_format'],
    format_analysis['total_revenue']
)

plt.title('Total Revenue by Store Format')
plt.xlabel('Store Format')
plt.ylabel('Total Revenue (ZAR)')

# Add revenue labels
for i, value in enumerate(format_analysis['total_revenue']):
    plt.text(i, value + 100000, f'R{value:,.0f}', ha='center')

plt.tight_layout()
plt.show()

# COMMAND ----------

# Analyse revenue by province and store format
province_format_analysis = combined_data.groupby(
    ['province', 'store_format']
).agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_order_value=('basket_value_zar', 'mean')
).reset_index()

# Sort by province and highest revenue
province_format_analysis = province_format_analysis.sort_values(
    by=['province', 'total_revenue'],
    ascending=[True, False]
)

province_format_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC  Create a comparison chart
# MAGIC Let's compare revenue across provinces and store formats.

# COMMAND ----------

# Convert revenue values into numeric format
province_format_analysis['total_revenue'] = pd.to_numeric(
    province_format_analysis['total_revenue'],
    errors='coerce'
)

# Check the data type
province_format_analysis['total_revenue'].dtype

# COMMAND ----------

import matplotlib.pyplot as plt

# Reshape the data for the chart
revenue_comparison = province_format_analysis.pivot(
    index='province',
    columns='store_format',
    values='total_revenue'
)

# Create a grouped bar chart
revenue_comparison.plot(
    kind='bar',
    figsize=(10, 6)
)

plt.title('Revenue by Province and Store Format')
plt.xlabel('Province')
plt.ylabel('Total Revenue (ZAR)')
plt.xticks(rotation=0)
plt.legend(title='Store Format')
plt.tight_layout()
plt.show()

# COMMAND ----------

# Analyse sales performance by day of the week
day_analysis = combined_data.groupby('day_of_week').agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_order_value=('basket_value_zar', 'mean')
).reset_index()

# Sort by highest revenue
day_analysis = day_analysis.sort_values(
    by='total_revenue',
    ascending=False
)

day_analysis

# COMMAND ----------

import matplotlib.pyplot as plt

# Create a chart showing revenue by day
plt.figure(figsize=(10, 5))

plt.bar(
    day_analysis['day_of_week'],
    day_analysis['total_revenue']
)

plt.title('Total Revenue by Day of the Week')
plt.xlabel('Day of the Week')
plt.ylabel('Total Revenue (ZAR)')
plt.xticks(rotation=45)

plt.tight_layout()
plt.show()

# COMMAND ----------

# Extract the month from the transaction date
combined_data['month'] = pd.to_datetime(
    combined_data['transaction_date']
).dt.to_period('M').astype(str)

# Calculate monthly sales performance
monthly_sales = combined_data.groupby('month').agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_order_value=('basket_value_zar', 'mean')
).reset_index()

# Display monthly results
monthly_sales

# COMMAND ----------

import matplotlib.pyplot as plt

# Create a line chart showing monthly revenue
plt.figure(figsize=(12, 5))

plt.plot(
    monthly_sales['month'],
    monthly_sales['total_revenue'],
    marker='o'
)

plt.title('Monthly Revenue Trend - 2025')
plt.xlabel('Month')
plt.ylabel('Total Revenue (ZAR)')
plt.xticks(rotation=45)

plt.tight_layout()
plt.show()

# COMMAND ----------

# Analyse revenue and stockouts by store
stockout_sales_analysis = combined_data.groupby(
    ['store_id', 'store_name']
).agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_stockouts=('total_stockouts', 'first'),
    total_stockout_hours=('total_stockout_hours', 'first')
).reset_index()

# Sort stores by highest stockout incidents
stockout_sales_analysis = stockout_sales_analysis.sort_values(
    by='total_stockouts',
    ascending=False
)

stockout_sales_analysis

# COMMAND ----------

# Check missing values in the stockout summary
stockout_sales_analysis[
    stockout_sales_analysis['total_stockouts'].isna()
]

# COMMAND ----------

stockout_sales_analysis[
    stockout_sales_analysis[
        ['total_stockouts', 'total_stockout_hours']
    ].isna().any(axis=1)
]

# COMMAND ----------

# Group stores according to whether they experienced stockouts
stockout_comparison = stockout_sales_analysis.copy()

stockout_comparison['stockout_status'] = stockout_comparison[
    'total_stockouts'
].apply(
    lambda x: 'With Stockouts' if x > 0 else 'Without Stockouts'
)

# Compare average revenue between the two groups
revenue_by_stockout_status = stockout_comparison.groupby(
    'stockout_status'
).agg(
    number_of_stores=('store_id', 'nunique'),
    average_revenue=('total_revenue', 'mean')
).reset_index()

revenue_by_stockout_status

# COMMAND ----------

import matplotlib.pyplot as plt

plt.figure(figsize=(8, 5))

plt.bar(
    revenue_by_stockout_status['stockout_status'],
    revenue_by_stockout_status['average_revenue']
)

plt.title('Average Store Revenue by Stockout Status')
plt.xlabel('Stockout Status')
plt.ylabel('Average Revenue (ZAR)')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## FreshMart Case Study – EDA Summary
# MAGIC
# MAGIC ### 1. Overall Sales Performance
# MAGIC - Total revenue: **R17,696,114**
# MAGIC - Total transactions: **64,330**
# MAGIC - Average order value: **R275.08**
# MAGIC - Total items sold: **865,115**
# MAGIC
# MAGIC ### 2. Key Findings
# MAGIC - **Province:** Gauteng generated the highest revenue.
# MAGIC - **Stores:** ST1013 was the highest-revenue store.
# MAGIC - **Loyalty:** Loyalty members had a higher average order value than non-members.
# MAGIC - **Payment methods:** Card payments generated the highest revenue.
# MAGIC - **Store format:** Large stores generated the highest revenue.
# MAGIC - **Sales trends:** May recorded the highest monthly revenue, while November had the most transactions.
# MAGIC - **Stockouts:** November recorded the highest number of stockout incidents.
# MAGIC - **Stockout comparison:** Stores without recorded stockouts had a higher average revenue than stores with recorded stockouts.
# MAGIC
# MAGIC ### 3. Business Recommendations
# MAGIC 1. Strengthen sales strategies in Gauteng while identifying opportunities to grow in other provinces.
# MAGIC 2. Investigate the practices of high-performing stores and share successful approaches.
# MAGIC 3. Encourage customer loyalty programme participation.
# MAGIC 4. Maintain reliable card payment facilities while supporting other payment options.
# MAGIC 5. Monitor stock levels and investigate recurring stockout incidents.
# MAGIC 6. Review monthly sales trends to improve stock planning and promotions.
# MAGIC
# MAGIC ### Conclusion
# MAGIC The EDA provided insights into FreshMart's sales performance, customer purchasing behaviour, store performance and stockout patterns. These findings can support better business decisions and guide the next stage of the case study.

# COMMAND ----------


# Make sure transaction_date is in datetime format
combined_data['transaction_date'] = pd.to_datetime(
    combined_data['transaction_date']
)

# Create a column to identify the half of the year
combined_data['half_year'] = combined_data['transaction_date'].dt.month.apply(
    lambda month: 'First Half' if month <= 6 else 'Second Half'
)

# Compare sales performance between the two halves
half_year_analysis = combined_data.groupby('half_year').agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    average_items_per_basket=('num_items', 'mean')
).reset_index()

half_year_analysis


# COMMAND ----------

# MAGIC %md
# MAGIC ### First-Half vs Second-Half Sales Comparison
# MAGIC
# MAGIC The analysis shows that FreshMart experienced an increase in transaction volume during the second half of 2025. However, total revenue decreased by approximately 3.86%.
# MAGIC
# MAGIC Average basket value declined by approximately 9.97%, while the average number of items per basket decreased by approximately 10.56%.
# MAGIC
# MAGIC These findings suggest that customers were making more purchases but spending less per visit and buying fewer items per basket. This supports the business concern about declining basket size.

# COMMAND ----------


# Calculate average basket value for each month
monthly_basket_analysis = combined_data.groupby('month').agg(
    average_basket_value=('basket_value_zar', 'mean'),
    average_items=('num_items', 'mean')
).reset_index()

monthly_basket_analysis


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 18: Monthly Basket Value Analysis
# MAGIC
# MAGIC The monthly analysis shows a consistent decline in customer spending and the number of items purchased per transaction throughout 2025.
# MAGIC
# MAGIC Average basket value decreased from R299.82 in January to R248.56 in December, representing a decline of approximately 17.1%. Average items per basket also decreased from 14.75 to 12.06.
# MAGIC
# MAGIC **Business insight:** Customers appear to be purchasing fewer items and spending less per visit as the year progresses. This supports the finding that declining basket sizes may be contributing to FreshMart's revenue challenges.

# COMMAND ----------

# Create groups based on the number of items in each basket
combined_data['basket_size'] = pd.cut(
    combined_data['num_items'],
    bins=[0, 5, 10, 20, float('inf')],
    labels=['Small', 'Medium', 'Large', 'Very Large']
)

# Count transactions in each basket-size group
basket_size_analysis = combined_data.groupby(
    'basket_size',
    observed=False
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean')
).reset_index()

basket_size_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 19: Basket Size Distribution
# MAGIC
# MAGIC The analysis shows that small baskets account for the highest number of transactions, followed by very large and large baskets. Medium baskets represent the smallest group.
# MAGIC
# MAGIC Small baskets have an average value of R76.96, while very large baskets average R497.33.
# MAGIC
# MAGIC **Business insight:** A substantial number of transactions are small shopping trips. FreshMart could investigate opportunities to encourage customers to purchase additional items through promotions, product bundles and targeted loyalty offers.

# COMMAND ----------

import matplotlib.pyplot as plt

# Create a bar chart showing the number of transactions by basket size
plt.figure(figsize=(9, 5))

plt.bar(
    basket_size_analysis['basket_size'].astype(str),
    basket_size_analysis['total_transactions']
)

plt.title('Transactions by Basket Size')
plt.xlabel('Basket Size')
plt.ylabel('Number of Transactions')

plt.tight_layout()
plt.show()

# COMMAND ----------

# Make sure both date columns use datetime format
combined_data['transaction_date'] = pd.to_datetime(
    combined_data['transaction_date']
)

combined_data['competitor_open_date'] = pd.to_datetime(
    combined_data['competitor_open_date'],
    errors='coerce'
)

# Calculate the number of days between each transaction
# and the competitor opening date
combined_data['days_from_competitor'] = (
    combined_data['transaction_date'] -
    combined_data['competitor_open_date']
).dt.days

# Keep transactions within 90 days before or after opening
competitor_analysis = combined_data[
    combined_data['days_from_competitor'].between(-90, 90)
].copy()

# Identify whether transactions happened before or after opening
competitor_analysis['competitor_period'] = competitor_analysis[
    'days_from_competitor'
].apply(
    lambda days: 'Before Opening' if days < 0 else 'After Opening'
)

# Compare sales performance
competitor_sales = competitor_analysis.groupby(
    'competitor_period'
).agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean')
).reset_index()

competitor_sales

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 21: Competitor Impact Analysis
# MAGIC
# MAGIC The analysis compared sales performance 90 days before and after a nearby competitor opened.
# MAGIC
# MAGIC Revenue decreased from R1,367,396.00 to R1,164,072.08, while transactions increased from 4,998 to 5,163. Average basket value declined from R273.58 to R225.46, representing a decrease of approximately 17.6%.
# MAGIC
# MAGIC **Business insight:** Although transaction volume increased, customers spent less per visit after the competitor opening. This suggests a possible relationship between competitor activity and declining basket values. However, the analysis does not establish causation.

# COMMAND ----------

import matplotlib.pyplot as plt

plt.figure(figsize=(8, 5))

plt.bar(
    competitor_sales['competitor_period'],
    competitor_sales['average_basket_value']
)

plt.title('Average Basket Value Before and After Competitor Opening')
plt.xlabel('Competitor Opening Period')
plt.ylabel('Average Basket Value (R)')

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC  investigating whether the decline is consistent across loyalty and non-loyalty customers, rather than assuming all customers changed their behaviour in the same way.

# COMMAND ----------

# Make sure transaction_date is in datetime format
combined_data['transaction_date'] = pd.to_datetime(
    combined_data['transaction_date']
)

# Create the half-year column
combined_data['half_year'] = combined_data['transaction_date'].dt.month.apply(
    lambda month: 'First Half' if month <= 6 else 'Second Half'
)

# Check the new column
combined_data[['transaction_date', 'half_year']].head()

# COMMAND ----------

# Compare shopping behaviour by loyalty status
loyalty_half_analysis = combined_data.groupby(
    ['half_year', 'is_loyalty_member']
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    average_items_per_basket=('num_items', 'mean')
).reset_index()

loyalty_half_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### H1: Changing Shopping Behaviour
# MAGIC
# MAGIC The analysis compared loyalty and non-loyalty customers during the first and second halves of 2025.
# MAGIC
# MAGIC Non-loyalty customers experienced a 12.29% decline in average basket value, while loyalty customers experienced a 7.04% decline. Average items per basket also decreased in both groups.
# MAGIC
# MAGIC **Conclusion:** The evidence supports the hypothesis that customers were purchasing fewer items and spending less per transaction. The decline was more pronounced among non-loyalty customers.

# COMMAND ----------

stockouts.head()

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare daily sales and stockout data

# COMMAND ----------

# Make sure the dates use the correct datetime format
combined_data['transaction_date'] = pd.to_datetime(
    combined_data['transaction_date']
)

stockouts['date'] = pd.to_datetime(stockouts['date'])

# Calculate daily sales for each store
daily_sales = combined_data.groupby(
    ['store_id', 'transaction_date']
).agg(
    daily_revenue=('basket_value_zar', 'sum'),
    daily_transactions=('transaction_id', 'nunique')
).reset_index()

# Summarise stockout incidents by store and date
daily_stockouts = stockouts.groupby(
    ['store_id', 'date']
).agg(
    total_stockout_incidents=('stockout_id', 'count'),
    total_stockout_hours=('duration_hours', 'sum')
).reset_index()

# Match stockout records to daily sales
daily_sales_analysis = daily_sales.merge(
    daily_stockouts,
    left_on=['store_id', 'transaction_date'],
    right_on=['store_id', 'date'],
    how='left'
)

# Fill days without recorded stockouts with zero
daily_sales_analysis['total_stockout_incidents'] = (
    daily_sales_analysis['total_stockout_incidents'].fillna(0)
)

daily_sales_analysis['total_stockout_hours'] = (
    daily_sales_analysis['total_stockout_hours'].fillna(0)
)

# Identify days with and without recorded stockouts
daily_sales_analysis['stockout_status'] = daily_sales_analysis[
    'total_stockout_incidents'
].apply(
    lambda incidents: 'With Stockouts' if incidents > 0
    else 'Without Stockouts'
)

# Keep the six affected stores and the period covered by stockout records
affected_stores = stockouts['store_id'].unique()

start_date = stockouts['date'].min()
end_date = stockouts['date'].max()

daily_sales_analysis = daily_sales_analysis[
    (daily_sales_analysis['store_id'].isin(affected_stores)) &
    (daily_sales_analysis['transaction_date'].between(start_date, end_date))
]

daily_sales_analysis

# COMMAND ----------

# Display the DataFrame variables currently available
[name for name, value in globals().items()
 if isinstance(value, pd.DataFrame)]

# COMMAND ----------

# Compare daily sales on store-days with and without stockouts
stockout_impact_analysis = daily_sales_analysis.groupby(
    'stockout_status'
).agg(
    total_store_days=('store_id', 'count'),
    average_daily_revenue=('daily_revenue', 'mean'),
    average_daily_transactions=('daily_transactions', 'mean'),
    average_stockout_hours=('total_stockout_hours', 'mean')
).reset_index()

stockout_impact_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### H2: Product Availability and Stockouts
# MAGIC
# MAGIC The analysis compared daily sales on store-days with recorded stockouts against store-days without recorded stockouts.
# MAGIC
# MAGIC Store-days with stockouts recorded average daily revenue of R1,223.83, compared with R1,115.01 for unaffected store-days. Average daily transactions were also higher on affected store-days.
# MAGIC
# MAGIC **Conclusion:** The results do not demonstrate that stockouts reduced sales. The hypothesis remains inconclusive because differences in store characteristics and trading conditions may influence the comparison. Further investigation is required.

# COMMAND ----------

# Compare daily sales for each store
store_stockout_comparison = daily_sales_analysis.groupby(
    ['store_id', 'stockout_status']
).agg(
    total_store_days=('transaction_date', 'count'),
    average_daily_revenue=('daily_revenue', 'mean'),
    average_daily_transactions=('daily_transactions', 'mean')
).reset_index()

store_stockout_comparison

# COMMAND ----------

# MAGIC %md
# MAGIC ### Further Investigation: Stockouts by Store
# MAGIC
# MAGIC A store-level comparison showed that five of the six affected stores recorded higher average daily revenue on stockout days. ST1040 was the only store where average daily revenue was lower on stockout days.
# MAGIC
# MAGIC **Conclusion:** The findings do not establish a negative relationship between stockouts and overall store revenue. The hypothesis remains inconclusive because other trading conditions may influence the results.

# COMMAND ----------

# Check stores with recorded competitor opening dates
competitor_stores = combined_data[
    combined_data['competitor_open_date'].notna()
][['store_id', 'store_name', 'competitor_open_date']].drop_duplicates()

competitor_stores

# COMMAND ----------

# Make sure the dates are in datetime format
combined_data['transaction_date'] = pd.to_datetime(
    combined_data['transaction_date']
)

combined_data['competitor_open_date'] = pd.to_datetime(
    combined_data['competitor_open_date']
)

# Calculate the number of days from competitor opening
combined_data['days_from_competitor'] = (
    combined_data['transaction_date'] -
    combined_data['competitor_open_date']
).dt.days

# Keep transactions within 90 days before or after opening
competitor_analysis = combined_data[
    combined_data['days_from_competitor'].between(-90, 90)
].copy()

competitor_analysis.shape

# COMMAND ----------

# Label transactions as before or after competitor opening
competitor_analysis['competitor_period'] = competitor_analysis[
    'days_from_competitor'
].apply(
    lambda days: 'Before Opening' if days < 0 else 'After Opening'
)

# Compare sales for each store
competitor_store_comparison = competitor_analysis.groupby(
    ['store_id', 'store_name', 'competitor_period']
).agg(
    total_revenue=('basket_value_zar', 'sum'),
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean')
).reset_index()

competitor_store_comparison

# COMMAND ----------

# MAGIC %md
# MAGIC ### H3: Competitor Activity
# MAGIC
# MAGIC The analysis compared average basket values across 12 stores during the 90-day periods before and after recorded competitor openings.
# MAGIC
# MAGIC Average basket value decreased from R274.53 before competitor openings to R227.01 afterwards, representing an approximate decline of 17.3%. All 12 stores experienced a decline.
# MAGIC
# MAGIC **Conclusion:** The findings support an association between competitor activity and reduced basket value. However, they do not establish causation because other market and seasonal factors may have influenced customer spending.

# COMMAND ----------

# Compare average basket values before and after competitor openings
competitor_aov_pivot = competitor_store_comparison.pivot(
    index='store_id',
    columns='competitor_period',
    values='average_basket_value'
).reset_index()

# Calculate percentage change in average basket value
competitor_aov_pivot['percentage_change'] = (
    (competitor_aov_pivot['After Opening'] -
     competitor_aov_pivot['Before Opening']) /
    competitor_aov_pivot['Before Opening']
) * 100

competitor_aov_pivot

# COMMAND ----------

# MAGIC %md
# MAGIC ### Competitor Impact by Store
# MAGIC
# MAGIC All 12 stores experienced a decline in average basket value following competitor openings. ST1024 recorded the largest decline at approximately 20.85%, while ST1021 recorded the smallest decline at approximately 10.79%.
# MAGIC
# MAGIC **Conclusion:** The consistent declines strengthen the evidence of an association between competitor activity and reduced basket value. However, further investigation is required before attributing the decline directly to competitors.

# COMMAND ----------

# Compare average spending by loyalty membership
loyalty_impact = combined_data.groupby(
    'is_loyalty_member'
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    average_items_per_basket=('num_items', 'mean')
).reset_index()

loyalty_impact

# COMMAND ----------

# MAGIC %md
# MAGIC ### H4: Customer Loyalty
# MAGIC
# MAGIC The analysis compared loyalty and non-loyalty customers. Loyalty members recorded an average basket value of R294.12, compared with R259.79 for non-loyalty customers. Loyalty members also purchased more items per transaction.
# MAGIC
# MAGIC **Conclusion:** The findings support an association between loyalty membership and higher basket spending. Loyalty members may represent an opportunity for targeted retention and promotional strategies.

# COMMAND ----------

# Compare average basket value by province and half-year
province_half_analysis = combined_data.groupby(
    ['province', 'half_year']
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    average_items_per_basket=('num_items', 'mean')
).reset_index()

province_half_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### H5: Provincial Performance
# MAGIC
# MAGIC Average basket value declined across all three provinces during the second half of 2025. Gauteng recorded the largest decline at approximately 11.56%, followed by Western Cape at 8.86% and KwaZulu-Natal at 7.86%.
# MAGIC
# MAGIC **Conclusion:** The decline is widespread across provinces, although Gauteng experienced the greatest reduction. This suggests that the issue is not isolated to one geographical region.

# COMMAND ----------

# Compare basket value by store format and half-year
format_half_analysis = combined_data.groupby(
    ['store_format', 'half_year']
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    average_items_per_basket=('num_items', 'mean')
).reset_index()

format_half_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### Store-Format Performance
# MAGIC
# MAGIC Average basket value declined across all store formats during the second half of 2025. Large stores recorded the largest decline at approximately 11.19%, followed by Medium stores at 9.02% and Express stores at 8.11%.
# MAGIC
# MAGIC **Conclusion:** The decline affects all store formats, with Large stores experiencing the greatest reduction. This supports the hypothesis that the problem is widespread rather than isolated to one store format.

# COMMAND ----------

# Compare average basket value for each store across both halves
store_half_analysis = combined_data.groupby(
    ['store_id', 'store_name', 'half_year']
).agg(
    average_basket_value=('basket_value_zar', 'mean'),
    total_transactions=('transaction_id', 'nunique')
).reset_index()

# Arrange first-half and second-half results side by side
store_half_pivot = store_half_analysis.pivot(
    index=['store_id', 'store_name'],
    columns='half_year',
    values='average_basket_value'
).reset_index()

# Calculate percentage decline
store_half_pivot['percentage_change'] = (
    (store_half_pivot['Second Half'] -
     store_half_pivot['First Half']) /
    store_half_pivot['First Half']
) * 100

# Show stores with the largest declines first
store_half_pivot.sort_values(
    'percentage_change'
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Store-Level Performance
# MAGIC
# MAGIC A comparison of all 42 stores showed that 41 experienced a decline in average basket value between the first and second halves of 2025. ST1033 (Durban 5) recorded the largest decline at 20.20%, followed by ST1035 (Durban 4) at 19.06%. ST1037 was the only store to record an increase, at 2.04%.
# MAGIC
# MAGIC **Conclusion:** The decline is widespread across the store network, but its severity differs by location. Stores with the largest declines should receive priority investigation.

# COMMAND ----------

# Compare basket-value distribution across both halves
basket_distribution = combined_data.groupby('half_year').agg(
    minimum_basket_value=('basket_value_zar', 'min'),
    median_basket_value=('basket_value_zar', 'median'),
    average_basket_value=('basket_value_zar', 'mean'),
    maximum_basket_value=('basket_value_zar', 'max'),
    lower_quartile=('basket_value_zar', lambda x: x.quantile(0.25)),
    upper_quartile=('basket_value_zar', lambda x: x.quantile(0.75))
).reset_index()

basket_distribution

# COMMAND ----------

# Convert basket values to numeric format
combined_data['basket_value_zar'] = pd.to_numeric(
    combined_data['basket_value_zar']
).astype(float)

# COMMAND ----------

# Compare basket values by loyalty status and half-year
loyalty_basket_comparison = combined_data.groupby(
    ['half_year', 'is_loyalty_member']
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    median_basket_value=('basket_value_zar', 'median'),
    average_items=('num_items', 'mean')
).reset_index()

loyalty_basket_comparison

# COMMAND ----------

# MAGIC %md
# MAGIC ### Loyalty Segment Comparison
# MAGIC
# MAGIC Both loyalty and non-loyalty customers experienced a decline in average basket value between the first and second halves of 2025. Non-loyalty customers recorded a 12.29% decline, while loyalty customers recorded a 7.04% decline. Average items per transaction also decreased in both groups.
# MAGIC
# MAGIC **Conclusion:** The decline is present across both customer segments and is not explained by loyalty-group mix alone. This supports the hypothesis that shopping behaviour changed during the year.

# COMMAND ----------

# Compare basket performance by store format
format_half_analysis = combined_data.groupby(
    ['half_year', 'store_format']
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    average_items=('num_items', 'mean')
).reset_index()

format_half_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### Store Format Comparison
# MAGIC
# MAGIC All three store formats experienced a decline in average basket value between the first and second halves of 2025. Large stores recorded the largest decline at 11.19%, followed by Medium stores at 9.02% and Express stores at 8.11%. Average items per transaction also decreased across all formats.
# MAGIC
# MAGIC **Conclusion:** The decline is consistent across store formats, suggesting a broader change in shopping behaviour rather than an issue isolated to one format.

# COMMAND ----------

# Compare basket performance by province
province_half_analysis = combined_data.groupby(
    ['half_year', 'province']
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    average_items=('num_items', 'mean')
).reset_index()

province_half_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### Provincial Performance Comparison
# MAGIC
# MAGIC All three provinces experienced a decline in average basket value between the first and second halves of 2025. Gauteng recorded the largest decline at 11.56%, followed by Western Cape at 8.86% and KwaZulu-Natal at 7.86%. Average items per transaction also decreased across all provinces.
# MAGIC
# MAGIC **Conclusion:** The decline is widespread geographically and is not isolated to a single province. Gauteng should receive priority attention because it recorded the largest reduction.

# COMMAND ----------

# Analyse monthly transactions and average basket value
monthly_trend = combined_data.groupby(
    combined_data['transaction_date'].dt.month
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean'),
    average_items=('num_items', 'mean')
).reset_index()

monthly_trend = monthly_trend.rename(
    columns={'transaction_date': 'month'}
)

monthly_trend

# COMMAND ----------

# MAGIC %md
# MAGIC ### Monthly Sales and Basket Trend
# MAGIC
# MAGIC Average basket value declined from R299.82 in January to R248.56 in December 2025, representing an approximate 17.1% reduction. Average items per transaction also decreased from 14.75 to 12.06. Meanwhile, transaction volumes generally increased towards the end of the year, reaching their highest level in November.
# MAGIC
# MAGIC **Conclusion:** Transaction activity increased while average basket spending declined. This supports the central finding that the business experienced smaller customer baskets during 2025.

# COMMAND ----------

# Count stores with declining or increasing monthly basket values
monthly_store_analysis = combined_data.groupby(
    [combined_data['transaction_date'].dt.month, 'store_id']
).agg(
    average_basket_value=('basket_value_zar', 'mean')
).reset_index()

monthly_store_analysis

# COMMAND ----------

# Compare January and December basket values for each store
store_month_comparison = monthly_store_analysis[
    monthly_store_analysis['transaction_date'].isin([1, 12])
].pivot(
    index='store_id',
    columns='transaction_date',
    values='average_basket_value'
).reset_index()

# Calculate percentage change from January to December
store_month_comparison['percentage_change'] = (
    (store_month_comparison[12] - store_month_comparison[1])
    / store_month_comparison[1]
) * 100

store_month_comparison

# COMMAND ----------

# Calculate overall store-level change
store_change_summary = {
    'stores_analysed': len(store_month_comparison),
    'stores_with_decline': (
        store_month_comparison['percentage_change'] < 0
    ).sum(),
    'stores_with_increase': (
        store_month_comparison['percentage_change'] > 0
    ).sum(),
    'average_percentage_change': (
        store_month_comparison['percentage_change'].mean()
    )
}

store_change_summary

# COMMAND ----------

# Identify the five stores with the largest declines
store_month_comparison.sort_values(
    by='percentage_change'
).head(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stores Requiring Priority Investigation
# MAGIC
# MAGIC The five stores with the largest January-to-December declines were ST1024, ST1008, ST1035, ST1004 and ST1021. ST1024 recorded the largest reduction at 38.87%, followed by ST1008 at 36.33% and ST1035 at 36.23%.
# MAGIC
# MAGIC **Conclusion:** These five stores should receive priority investigation to identify possible contributing factors, including competitor activity, product availability, pricing and changes in customer purchasing behaviour.

# COMMAND ----------

# Create a copy of stores with recorded competitor opening dates
competitor_check = combined_data[
    combined_data['competitor_open_date'].notna()
].copy()

# Make sure both date columns use datetime format
competitor_check['transaction_date'] = pd.to_datetime(
    competitor_check['transaction_date']
)

competitor_check['competitor_open_date'] = pd.to_datetime(
    competitor_check['competitor_open_date']
)

# Calculate the number of days before or after competitor opening
competitor_check['days_from_competitor'] = (
    competitor_check['transaction_date']
    - competitor_check['competitor_open_date']
).dt.days

# Keep transactions within 90 days before and after opening
competitor_check = competitor_check[
    competitor_check['days_from_competitor'].between(-90, 90)
].copy()

# Separate the periods
competitor_check['period'] = competitor_check[
    'days_from_competitor'
].apply(
    lambda days: 'Before Opening' if days < 0 else 'After Opening'
)

# Check the coverage of each comparison period
competitor_window_summary = competitor_check.groupby(
    ['store_id', 'period']
).agg(
    transaction_count=('transaction_id', 'nunique'),
    first_transaction_date=('transaction_date', 'min'),
    last_transaction_date=('transaction_date', 'max'),
    days_with_transactions=('transaction_date', 'nunique')
).reset_index()

competitor_window_summary

# COMMAND ----------

# Get competitor opening dates for each store
competitor_dates = stores[
    ['store_id', 'competitor_open_date']
].dropna().drop_duplicates()

# Convert dates to datetime
competitor_dates['competitor_open_date'] = pd.to_datetime(
    competitor_dates['competitor_open_date']
)

# Join competitor dates to transaction data
balanced_competitor_data = combined_data.merge(
    competitor_dates,
    on='store_id',
    how='inner',
    suffixes=('', '_store')
)

# Calculate days from competitor opening
balanced_competitor_data['days_from_competitor'] = (
    balanced_competitor_data['transaction_date']
    - balanced_competitor_data['competitor_open_date_store']
).dt.days

# Calculate available days after each competitor opening
dataset_end = combined_data['transaction_date'].max()

balanced_competitor_data['window_days'] = (
    (dataset_end - balanced_competitor_data['competitor_open_date_store']).dt.days + 1
).clip(upper=90)

# Keep equal-length periods before and after opening
balanced_competitor_data = balanced_competitor_data[
    (balanced_competitor_data['days_from_competitor'] >=
     -balanced_competitor_data['window_days']) &
    (balanced_competitor_data['days_from_competitor'] <
     balanced_competitor_data['window_days'])
].copy()

# Label the comparison periods
balanced_competitor_data['period'] = balanced_competitor_data[
    'days_from_competitor'
].apply(
    lambda days: 'Before Opening' if days < 0 else 'After Opening'
)

# Calculate average basket value
balanced_competitor_analysis = balanced_competitor_data.groupby(
    ['store_id', 'period']
).agg(
    total_transactions=('transaction_id', 'nunique'),
    average_basket_value=('basket_value_zar', 'mean')
).reset_index()

balanced_competitor_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ### Competitor Activity Analysis
# MAGIC
# MAGIC A comparison of average basket values before and after nearby competitor openings was conducted across 12 stores using equal-length observation windows for each store. All 12 stores recorded a decline in average basket value. The average decreased from approximately R275.11 before competitor openings to R227.47 afterwards, representing a reduction of approximately 17.32%.
# MAGIC
# MAGIC **Conclusion:** The findings support the competitor activity hypothesis. However, this is an observed association and does not prove that competitor openings caused the decline. Other factors, including pricing, seasonality and customer behaviour, may also have contributed.

# COMMAND ----------

# Compare before and after competitor opening for each store
competitor_pivot = balanced_competitor_analysis.pivot(
    index='store_id',
    columns='period',
    values='average_basket_value'
).reset_index()

# Calculate percentage change
competitor_pivot['percentage_change'] = (
    (competitor_pivot['After Opening'] -
     competitor_pivot['Before Opening'])
    / competitor_pivot['Before Opening']
) * 100

# Display stores with the largest declines first
competitor_pivot.sort_values(
    by='percentage_change'
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Store-Level Competitor Comparison
# MAGIC
# MAGIC All 12 stores recorded a decline in average basket value after nearby competitor openings. ST1024 experienced the largest decline at 21.88%, followed by ST1004 at 20.12%. ST1021 recorded the smallest decline at 10.36%.
# MAGIC
# MAGIC **Conclusion:** The consistent declines across all 12 stores provide further evidence supporting the competitor activity hypothesis. However, the analysis identifies an association rather than proving causation.

# COMMAND ----------

# Create a summary of the five research hypotheses
hypothesis_summary = pd.DataFrame({
    'hypothesis': [
        'Changing shopping behaviour',
        'Product availability and stockouts',
        'Competitor activity',
        'Customer loyalty differences',
        'Store and regional differences'
    ],
    'finding': [
        'Basket value and items per transaction declined',
        'Stockout results were mixed across stores',
        'All 12 stores recorded lower basket values after competitor openings',
        'Both loyalty and non-loyalty customers experienced declines',
        'Declines occurred across stores, provinces and formats'
    ],
    'evaluation': [
        'Supported',
        'Inconclusive',
        'Supported',
        'Supported',
        'Supported'
    ]
})

hypothesis_summary

# COMMAND ----------

# MAGIC %md
# MAGIC creating a simple priority table for the business.

# COMMAND ----------

# Create prioritised business recommendations
recommendations = pd.DataFrame({
    'priority': [
        'High',
        'High',
        'High',
        'Medium'
    ],
    'recommendation': [
        'Investigate declining basket values and identify ways to encourage additional purchases',
        'Investigate competitor activity in affected store locations',
        'Review pricing, promotions and product availability',
        'Monitor stockouts and improve replenishment processes'
    ],
    'responsible_team': [
        'Retail Operations',
        'Retail Operations',
        'Pricing and Merchandising',
        'Store Operations'
    ],
    'success_measure': [
        'Increase average basket value and items per transaction',
        'Improve basket performance in affected stores',
        'Improve average basket value and customer purchasing behaviour',
        'Reduce stockout incidents and stockout duration'
    ]
})

recommendations

# COMMAND ----------

# Add implementation details to each recommendation
recommendation_plan = pd.DataFrame({
    'priority': [
        'High',
        'High',
        'High',
        'Medium'
    ],
    'action': [
        'Investigate declining basket values and encourage additional purchases',
        'Investigate competitor activity in affected store locations',
        'Review pricing, promotions and product availability',
        'Improve stock monitoring and replenishment processes'
    ],
    'expected_impact': [
        'Improve average basket value and items purchased',
        'Identify competitive pressures and protect store performance',
        'Improve customer purchasing behaviour and product availability',
        'Reduce stockout incidents and duration'
    ],
    'effort': [
        'Medium',
        'Medium',
        'High',
        'Medium'
    ],
    'owner': [
        'Retail Operations',
        'Retail Operations',
        'Pricing and Merchandising',
        'Store Operations'
    ],
    'risk': [
        'Promotions may reduce profit margins',
        'Other factors may explain the decline',
        'Discounts may reduce profitability',
        'Replenishment improvements may increase operating costs'
    ],
    'success_metric': [
        'Average basket value and average items per transaction',
        'Average basket value and revenue trends in affected stores',
        'Average basket value, items per transaction and profit margin',
        'Number of stockouts and total stockout hours'
    ],
    'test_design': [
        'Pilot a basket-building initiative in selected stores and compare with similar stores',
        'Compare affected stores with similar stores without recorded competitor openings',
        'Test selected pricing and promotion changes in pilot stores against control stores',
        'Test improved replenishment in selected stores and compare stockout results'
    ]
})

recommendation_plan

# COMMAND ----------

# MAGIC %md Creating the monitoring KPI table
# MAGIC
# MAGIC We need to show how FreshMart can monitor performance after implementing the recommendations.

# COMMAND ----------


# Create a table of KPIs to monitor FreshMart's performance
monitoring_kpis = pd.DataFrame({
    'metric': [
        'Average basket value',
        'Average items per transaction',
        'Total transactions',
        'Total revenue',
        'Stockout incidents',
        'Total stockout hours',
        'Competitor-affected store performance'
    ],
    'definition': [
        'Average rand value spent per transaction',
        'Average number of items purchased per transaction',
        'Number of transactions recorded',
        'Total revenue represented in the dataset',
        'Number of recorded stockout incidents',
        'Total hours of recorded stockouts',
        'Basket value and revenue trends in affected stores'
    ],
    'frequency': [
        'Monthly',
        'Monthly',
        'Monthly',
        'Monthly',
        'Monthly',
        'Monthly',
        'Monthly'
    ],
    'responsible_team': [
        'Retail Operations',
        'Retail Operations',
        'Retail Operations',
        'Finance',
        'Store Operations',
        'Store Operations',
        'Retail Operations'
    ]
})

monitoring_kpis


# COMMAND ----------


# Summarise the main business problem using the first-half
# and second-half results

problem_summary = pd.DataFrame({
    'metric': [
        'Revenue',
        'Transactions',
        'Average basket value',
        'Average items per transaction'
    ],
    'first_half': [
        9022059.33,
        31109,
        290.01,
        14.22
    ],
    'second_half': [
        8674054.67,
        33221,
        261.10,
        12.72
    ],
    'percentage_change': [
        -3.86,
        6.79,
        -9.97,
        -10.56
    ]
})

problem_summary


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Business Problem: Why Is Our Basket Getting Smaller?
# MAGIC
# MAGIC The analysis compared FreshMart's first-half and second-half performance in 2025.
# MAGIC
# MAGIC The findings show that:
# MAGIC
# MAGIC - Revenue decreased by **3.86%**.
# MAGIC - Transactions increased by **6.79%**.
# MAGIC - Average basket value decreased by **9.97%**.
# MAGIC - Average items per transaction decreased by **10.56%**.
# MAGIC
# MAGIC This indicates that although more transactions were recorded in the second half of the year, customers were spending less and purchasing fewer items per transaction.
# MAGIC
# MAGIC The main business problem is therefore declining basket value and basket size, rather than a decline in transaction volume.
# MAGIC
# MAGIC FreshMart should investigate customer purchasing behaviour, competitor activity, pricing, promotions and product availability to identify opportunities to improve basket performance.
# MAGIC