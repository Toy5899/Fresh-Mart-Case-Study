# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC 0. Importing libraries

# COMMAND ----------

import pandas as pd
import numpy as np

# COMMAND ----------

# MAGIC %md
# MAGIC 1. data ingestion

# COMMAND ----------

tnx = spark.table('freshmartdataset.dataset.stores')
stores = tnx.toPandas()
stores.head()
stores.tail()
display(stores)

# COMMAND ----------

stores.shape

# COMMAND ----------

stores.dtypes

# COMMAND ----------

stores.isnull().sum()

# COMMAND ----------

stores.describe()

# COMMAND ----------

stores.info()

# COMMAND ----------

stores.duplicated().sum()

# COMMAND ----------

display(stores["store_id"].duplicated().sum())

# COMMAND ----------

number_of_duplicates=duplicates=stores.duplicated().sum()
print(f"number of Duplicates is {number_of_duplicates}")

# COMMAND ----------

stores["store_format"].unique()

# COMMAND ----------

stores["store_format"].value_counts()

# COMMAND ----------

stores["province"].value_counts()

# COMMAND ----------

stores["floor_area_sqm"].describe().T

# COMMAND ----------

print(stores["floor_area_sqm"].min())
print(stores["floor_area_sqm"].mean())
print(stores["floor_area_sqm"].std())
print(stores["floor_area_sqm"].max())

# COMMAND ----------

stores["region_manager"].value_counts()

# COMMAND ----------

print(stores["opened_year"].min())
print(stores["opened_year"].max())

# COMMAND ----------

print(stores["has_nearby_competitor"].value_counts())

# COMMAND ----------

# MAGIC %md
# MAGIC checking missing competitor dates
# MAGIC

# COMMAND ----------

# df_stores is undefined; use stores instead

competitor_check = stores.groupby("has_nearby_competitor").agg(
    Total_Stores=("store_id", "count"),
    Missing_Dates=("competitor_open_date", lambda dates: dates.isnull().sum()),
    Available_Dates=("competitor_open_date", lambda dates: dates.notnull().sum())
).reset_index()

display(competitor_check)

# COMMAND ----------


# Display stores that have nearby competitors
competitor_stores = stores[
stores["has_nearby_competitor"] == "Yes"
]

# Show the store ID, province and competitor opening date
display(
    competitor_stores[
        ["store_id", "province", "competitor_open_date"]
    ]
)


# COMMAND ----------

# Undefined name `df_stores` fixed by replacing with `stores`

print("Earliest store opening year:")
display(stores["opened_year"].min())

print("Latest store opening year:")
display(stores["opened_year"].max())

print("Smallest store floor area:")
display(stores["floor_area_sqm"].min())

print("Largest store floor area:")
display(stores["floor_area_sqm"].max())

display(stores)

# COMMAND ----------

# Count how many times each store name appears
store_name_counts = stores["store_name"].value_counts()

# Display store names that appear more than once
display(store_name_counts[store_name_counts > 1])

# Display the records for repeated store names
repeated_store_names = stores[
    stores["store_name"].duplicated(keep=False)
]

display(repeated_store_names.sort_values("store_name"))

# COMMAND ----------

# MAGIC %md verifying that the missing dates match the stores without competitors.

# COMMAND ----------


# Count stores with and without competitors
display(stores["has_nearby_competitor"].value_counts())

# Check missing competitor opening dates
print("Missing competitor dates:")
print(stores["competitor_open_date"].isnull().sum())

# Check available competitor opening dates
print("Available competitor dates:")
print(stores["competitor_open_date"].notnull().sum())


# COMMAND ----------

# MAGIC %md
# MAGIC the missing and available dates also match:
# MAGIC - 30 missing dates.
# MAGIC - 12 available dates.
# MAGIC What does this tell us?
# MAGIC All 30 stores without nearby competitors have missing competitor opening dates.
# MAGIC
# MAGIC All 12 stores with nearby competitors have available opening dates.

# COMMAND ----------

# MAGIC %md
# MAGIC **converting competitor open date into a proper date format**

# COMMAND ----------


# Convert competitor_open_date into a proper date format
# Missing dates will remain missing (NaT)

stores["competitor_open_date"] = pd.to_datetime(
    stores["competitor_open_date"],
    errors="coerce"
)

# Check the data type and missing values
print("Data type:")
print(stores["competitor_open_date"].dtype)

print("\nMissing values:")
print(stores["competitor_open_date"].isnull().sum())


# COMMAND ----------


# Check stores with missing competitor opening dates

missing_dates = stores[stores["competitor_open_date"].isnull()]

# Display competitor status for these stores
display(missing_dates[["store_id", "has_nearby_competitor", "competitor_open_date"]])

# Count the competitor statuses
print("\nCompetitor status of stores with missing dates:")
print(missing_dates["has_nearby_competitor"].value_counts())


# COMMAND ----------


# Check missing values in all columns after handling dates

display(stores.isnull().sum())


# COMMAND ----------

# MAGIC %md Check for invalid floor areas
# MAGIC  check whether any store has an invalid floor area.

# COMMAND ----------


# Check for zero or negative floor areas
stores[stores["floor_area_sqm"] <= 0]


# COMMAND ----------

# MAGIC %md
# MAGIC What does this mean?
# MAGIC It means:
# MAGIC - No stores have a floor area of zero.
# MAGIC - No stores have a negative floor area.
# MAGIC - All 42 stores passed this check.

# COMMAND ----------

# MAGIC %md
# MAGIC Check opening years
# MAGIC  check whether any stores have invalid opening years.

# COMMAND ----------

# Check for opening years before 2000
stores[stores["opened_year"] < 2000]

# COMMAND ----------

# MAGIC %md
# MAGIC Check the valid store formats

# COMMAND ----------

# Check the unique store formats
print(stores["store_format"].unique())

# COMMAND ----------

# MAGIC %md
# MAGIC check the unique values for provinces to make sure there are no spelling differences or unexpected province names.

# COMMAND ----------

# Check all unique provinces
print(stores["province"].unique())

# COMMAND ----------

# Check the unique competitor status values
print(stores["has_nearby_competitor"].unique())

# COMMAND ----------

# Check the unique region managers
print(stores["region_manager"].unique())