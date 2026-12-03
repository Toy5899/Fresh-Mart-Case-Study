# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC **IMPORTING LIBRARIES**
# MAGIC

# COMMAND ----------


# Import pandas for working with datasets and tables
import pandas as pd

# Import numpy for numerical calculations
import numpy as np

# Import matplotlib for creating charts
import matplotlib.pyplot as plt


# COMMAND ----------

# MAGIC %md
# MAGIC **LOADING OUR TRANSACTION TABLE**

# COMMAND ----------



# Load the Transactions table from Databricks Catalog
df_transactions = spark.table("freshmartdataset.dataset.transaction").toPandas()

# Display the first 5 rows
display(df_transactions.head())




# COMMAND ----------

# MAGIC %md
# MAGIC **DATA INSPECTION**

# COMMAND ----------


# Check the number of rows and columns
df_transactions.shape


# COMMAND ----------

df_transactions.columns

# COMMAND ----------

df_transactions.dtypes

# COMMAND ----------

df_transactions.info

# COMMAND ----------

df_transactions.describe()

# COMMAND ----------

df_transactions.tail()

# COMMAND ----------

df_transactions.isnull().sum()

# COMMAND ----------

df_transactions.isnull().sum().sum()

# COMMAND ----------

df_transactions.duplicated().sum()

# COMMAND ----------

df_transactions['transaction_id'].duplicated().sum()

# COMMAND ----------

# Generate descriptive statistics for numerical columns
display(df_transactions[["num_items", "basket_value_zar"]].describe())

# COMMAND ----------

# Display statistics for basket value in South African rand
display(df_transactions["basket_value_zar"].describe())

# COMMAND ----------

# Convert basket_value_zar from object to numeric
df_transactions["basket_value_zar"] = pd.to_numeric(
    df_transactions["basket_value_zar"],
    errors="coerce"
)

# Check the new data type
print("New data type:", df_transactions["basket_value_zar"].dtype)

# Check descriptive statistics again
display(df_transactions["basket_value_zar"].describe())

# COMMAND ----------

# Check missing values after converting basket_value_zar
print("Missing basket values:",
      df_transactions["basket_value_zar"].isnull().sum())

# Check the data types of all columns
print("\nUpdated column data types:")
print(df_transactions.dtypes)

# COMMAND ----------

# Convert transaction_date into a proper datetime format
df_transactions["transaction_date"] = pd.to_datetime(
    df_transactions["transaction_date"],
    errors="coerce"
)

# Check the updated data type
print("Transaction date data type:",
      df_transactions["transaction_date"].dtype)

# Check the earliest and latest transaction dates
print("Earliest date:", df_transactions["transaction_date"].min())
print("Latest date:", df_transactions["transaction_date"].max())

# Check whether conversion created missing dates
print("Missing dates:",
      df_transactions["transaction_date"].isnull().sum())


# COMMAND ----------

# Count loyalty membership values
print("Loyalty membership counts:")
print(df_transactions["is_loyalty_member"].value_counts(dropna=False))

# Check the unique values
print("\nUnique loyalty membership values:")
print(df_transactions["is_loyalty_member"].unique())

# COMMAND ----------

# Count transactions by payment method
print("Payment method distribution:")
print(df_transactions["payment_method"].value_counts())

# Calculate payment method percentages
print("\nPayment method percentages:")
print(
    df_transactions["payment_method"]
    .value_counts(normalize=True)
    .mul(100)
    .round(2)
)

# COMMAND ----------

# Count the number of transactions for each day
day_transactions = (
    df_transactions["day_of_week"]
    .value_counts()
)

# Display transaction counts by day
display(day_transactions)

# COMMAND ----------

# Group transactions by day of the week
day_analysis = (
    df_transactions.groupby("day_of_week")
    .agg(
        Total_Transactions=("transaction_id", "count"),
        Average_Basket_Value=("basket_value_zar", "mean"),
        Total_Basket_Value=("basket_value_zar", "sum")
    )
    .round(2)
)

# Display the results
display(day_analysis)

# COMMAND ----------

# Create a month column from the transaction date
df_transactions["month"] = (
    df_transactions["transaction_date"].dt.month_name()
)

# Group transactions by month
monthly_analysis = (
    df_transactions.groupby("month")
    .agg(
        Total_Transactions=("transaction_id", "count"),
        Average_Basket_Value=("basket_value_zar", "mean"),
        Total_Basket_Value=("basket_value_zar", "sum")
    )
    .round(2)
)

# Display monthly performance
display(monthly_analysis)

# COMMAND ----------

# Create a month field in year-month format
df_transactions["transaction_month"] = (
    df_transactions["transaction_date"].dt.to_period("M")
)

# Display the first 10 transaction dates and their months
display(
    df_transactions[
        ["transaction_date", "transaction_month"]
    ].head(10)
)

# COMMAND ----------

# Convert the monthly period into readable year-month text
df_transactions["transaction_month"] = (
    df_transactions["transaction_date"].dt.strftime("%Y-%m")
)

# Display the transaction date and formatted month
display(
    df_transactions[
        ["transaction_date", "transaction_month"]
    ].head(10)
)

# COMMAND ----------

# Group transactions by month and calculate key performance metrics
monthly_analysis = (
    df_transactions.groupby("transaction_month")
    .agg(
        Total_Transactions=("transaction_id", "count"),
        Average_Basket_Value=("basket_value_zar", "mean"),
        Total_Basket_Value=("basket_value_zar", "sum")
    )
    .round(2)
    .reset_index()
)

# Display monthly results in chronological order
display(monthly_analysis)

# COMMAND ----------

# Group transactions by month and calculate average items per basket
monthly_items = (
    df_transactions.groupby("transaction_month")
    .agg(
        Average_Items=("num_items", "mean"),
        Total_Items=("num_items", "sum"),
        Total_Transactions=("transaction_id", "count")
    )
    .round(2)
    .reset_index()
)

# Display monthly item analysis
display(monthly_items)

# COMMAND ----------

# Group transactions by month
monthly_value_analysis = (
    df_transactions.groupby("transaction_month")
    .agg(
        Average_Basket_Value=("basket_value_zar", "mean"),
        Average_Items=("num_items", "mean")
    )
    .reset_index()
)

# Calculate average basket value per item
monthly_value_analysis["Average_Value_Per_Item"] = (
    monthly_value_analysis["Average_Basket_Value"] /
    monthly_value_analysis["Average_Items"]
)

# Round the results to two decimal places
monthly_value_analysis = monthly_value_analysis.round(2)

# Display the results
display(monthly_value_analysis)

# COMMAND ----------

# Compare shopping behaviour between loyalty and non-loyalty shoppers
loyalty_analysis = (
    df_transactions.groupby("is_loyalty_member")
    .agg(
        Total_Transactions=("transaction_id", "count"),
        Average_Basket_Value=("basket_value_zar", "mean"),
        Average_Items=("num_items", "mean"),
        Total_Basket_Value=("basket_value_zar", "sum")
    )
    .round(2)
    .reset_index()
)

# Display the loyalty analysis
display(loyalty_analysis)

# COMMAND ----------

# Compare monthly shopping behaviour by loyalty membership
monthly_loyalty = (
    df_transactions.groupby(
        ["transaction_month", "is_loyalty_member"]
    )
    .agg(
        Total_Transactions=("transaction_id", "count"),
        Average_Basket_Value=("basket_value_zar", "mean"),
        Average_Items=("num_items", "mean")
    )
    .round(2)
    .reset_index()
)

# Display the results
display(monthly_loyalty)

# COMMAND ----------

# Group transactions by store
store_analysis = (
    df_transactions.groupby("store_id")
    .agg(
        Total_Transactions=("transaction_id", "count"),
        Average_Basket_Value=("basket_value_zar", "mean"),
        Average_Items=("num_items", "mean"),
        Total_Basket_Value=("basket_value_zar", "sum")
    )
    .round(2)
    .reset_index()
)

# Sort stores from lowest to highest average basket value
store_analysis = store_analysis.sort_values(
    by="Average_Basket_Value",
    ascending=True
)

# Display the 10 stores with the lowest average basket values
display(store_analysis.head(10))

# COMMAND ----------

# Sort stores from highest to lowest average basket value
highest_stores = store_analysis.sort_values(
    by="Average_Basket_Value",
    ascending=False
)

# Display the 10 stores with the highest average basket values
display(highest_stores.head(10))

# COMMAND ----------

