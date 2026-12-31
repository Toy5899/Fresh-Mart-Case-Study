# 🛒 FreshMart: Why Is Our Basket Getting Smaller?

<p align="center">
  <img src="https://img.shields.io/badge/PROJECT-Retail%20Business%20Analysis-2563EB?style=for-the-badge" />
  <img src="https://img.shields.io/badge/TOOL-Python-yellow?style=for-the-badge" />
  <img src="https://img.shields.io/badge/PLATFORM-Databricks-EF4444?style=for-the-badge" />
  <img src="https://img.shields.io/badge/STATUS-Completed-success?style=for-the-badge" />
</p>

<p align="center">
  <i>Understanding customer shopping behaviour through data analytics.</i>
</p>

---

## 📊 1. Project Overview

The FreshMart case study, titled **"Why Is Our Basket Getting Smaller?"**, focuses on investigating a decline in average transaction value across FreshMart supermarkets in South Africa.

The business was experiencing a situation where customer footfall was increasing, but sales were remaining relatively unchanged. This raised concerns about customers spending less during each shopping visit.

The purpose of this project was to analyse retail transaction data, investigate possible reasons behind the decline in basket value and provide data-driven recommendations to help improve business performance.

Using Python in Databricks, I explored sales transactions, store information and stockout records to identify patterns and possible factors influencing customer spending.

## 🎯 2. Project Objectives

The main objectives of this project were to:

- 📉 Investigate the decline in average basket value.
- 🛒 Analyse customer purchasing behaviour.
- 📊 Compare sales performance across different periods.
- 🏬 Identify stores experiencing the largest declines.
- 📍 Compare performance across provinces and store formats.
- 👥 Investigate differences between loyalty and non-loyalty customers.
- 📦 Explore the possible impact of product stockouts.
- 🏪 Investigate the relationship between competitor activity and sales performance.
- 💡 Provide practical recommendations to improve basket value.

## 🛠️ 3. Tools and Technologies

| Tool | Purpose |
|---|---|
| 🐍 Python | Data analysis and preparation |
| 🐼 Pandas | Data manipulation and analysis |
| 🔢 NumPy | Numerical calculations |
| 📊 Matplotlib | Data visualisation |
| 📈 Seaborn | Exploratory data analysis |
| 🧱 Databricks | Data analysis environment |
| 🐙 GitHub | Project documentation and version control |

## 📂 4. Dataset Overview

The project used three datasets:

| Dataset | Description |
|---|---|
| Transactions | Customer purchases, basket values, items purchased and transaction details |
| Stores | Store locations, provinces, formats and operational information |
| Stockouts | Records of unavailable products and stockout durations |

### Dataset Information

- **Transactions:** 64,330 records.
- **Stores:** 42 stores.
- **Stockouts:** 119 stockout records.

The datasets were loaded and analysed using Databricks.

The three datasets were combined to support a broader analysis of sales performance, customer behaviour and stock availability.

## 🔍 5. Data Analysis Process

The project followed a structured data analytics workflow.

### Step 1: Data Exploration

- Loaded the available datasets.
- Inspected rows, columns and data types.
- Reviewed missing values.
- Examined the structure of the datasets.
- Identified the information required for the analysis.

### Step 2: Data Preparation

- Prepared the transaction data.
- Joined the transaction and store information.
- Integrated stockout information for further investigation.
- Checked the combined dataset.
- Prepared the data for analysis.

### Step 3: Exploratory Data Analysis (EDA)

The analysis explored:

- Total sales revenue.
- Average basket value.
- Transaction volumes.
- Number of items purchased.
- Monthly sales performance.
- Store performance.
- Provincial performance.
- Customer loyalty behaviour.
- Payment methods.
- Store formats.
- Stockout patterns.
- Competitor activity.

### Step 4: Business Analysis

The first half of 2025 was compared with the second half of 2025 to understand how retail performance changed over time.

The analysis also investigated possible reasons behind the decline in average basket value.

## 📈 6. Key Performance Findings

The following results were identified during the analysis.

### First Half vs Second Half of 2025

| Performance Metric | First Half | Second Half |
|---|---:|---:|
| Total Revenue | R9,022,059.33 | R8,674,054.67 |
| Transactions | 31,109 | 33,221 |
| Average Basket Value | R290.01 | R261.10 |
| Average Items per Transaction | 14.22 | 12.72 |

### Percentage Changes

| Metric | Change |
|---|---:|
| Total Revenue | -3.86% |
| Transactions | +6.79% |
| Average Basket Value | -9.97% |
| Average Items per Transaction | -10.56% |

### 📌 Main Finding

The analysis showed that transaction volumes increased by 6.79%, but average basket value declined by 9.97%.

This indicates that more transactions were taking place, while customers were spending less per transaction.

The average number of items purchased per transaction also declined, suggesting that customers were buying fewer items during each shopping visit.

## 🏬 7. Store Performance Analysis

The analysis covered 42 FreshMart stores.

The results showed that:

- 40 stores experienced a decline in average basket value.
- Only 2 stores recorded an increase.
- The average store-level change was approximately -16.01%.

The stores with the largest declines included:

| Store | Change in Average Basket Value |
|---|---:|
| ST1024 | -38.87% |
| ST1008 | -36.33% |
| ST1035 | -36.23% |
| ST1004 | -33.58% |
| ST1021 | -30.92% |

These findings highlighted the need for further investigation into store-level performance and possible operational challenges.

## 👥 8. Customer Loyalty Analysis

The analysis compared loyalty and non-loyalty customers.

The results showed that loyalty customers had a higher average basket value than non-loyalty customers in both halves of the year.

| Customer Group | First Half AOV | Second Half AOV |
|---|---:|---:|
| Non-Loyalty Customers | R277.61 | R243.48 |
| Loyalty Customers | R305.06 | R283.58 |

Both customer groups experienced a decline in average basket value.

This suggested that the decline was not limited to one customer group.

## 📍 9. Provincial and Store Format Analysis

The analysis compared average basket values across provinces and store formats.

### Provincial Performance

| Province | First Half AOV | Second Half AOV |
|---|---:|---:|
| Gauteng | R291.68 | R257.96 |
| KwaZulu-Natal | R289.62 | R266.86 |
| Western Cape | R287.83 | R262.32 |

All three provinces experienced a decline in average basket value.

### Store Format Performance

| Store Format | First Half AOV | Second Half AOV |
|---|---:|---:|
| Express | R284.87 | R261.77 |
| Large | R291.20 | R258.63 |
| Medium | R290.21 | R264.03 |

The decline was observed across all three store formats.

## 📦 10. Stockout Analysis

The stockout analysis investigated whether product availability could help explain the decline in basket value.

The dataset contained:

- 119 stockout records.
- 903 total stockout hours.
- An average stockout duration of approximately 7.59 hours.

The recorded stockouts were associated with the Household Cleaning category.

The analysis showed mixed results when comparing store-days with and without stockouts. Therefore, the available evidence was not sufficient to conclude that stockouts caused the overall decline in basket value.

## 🏪 11. Competitor Analysis

Competitor activity was investigated to understand whether nearby competitor openings could be associated with changes in FreshMart performance.

The analysis identified 12 stores with competitor opening dates.

The results showed:

| Performance Measure | Average Basket Value |
|---|---:|
| Before Competitor Opening | R273.58 |
| After Competitor Opening | R225.46 |

All 12 stores showed lower average basket values after the recorded competitor openings.

This supported competitor activity as a possible contributing factor. However, the analysis showed an association rather than proving that competitor openings directly caused the decline.

## 💡 12. Key Business Recommendations

Based on the findings, the following recommendations were proposed:

### 1. Introduce Basket-Building Strategies
Encourage customers to purchase additional products through relevant product bundles, cross-selling and promotional offers.

### 2. Investigate Competitor Activity
Review the performance of stores affected by nearby competitor openings and develop appropriate local strategies.

### 3. Improve Product Availability
Monitor stock levels and investigate recurring stockouts to reduce possible missed sales opportunities.

### 4. Strengthen Loyalty Programmes
Use customer purchasing information to develop relevant promotions and encourage repeat purchases.

### 5. Monitor Store Performance
Focus on stores experiencing the largest declines and investigate possible differences in customer behaviour and operational performance.

## 📌 13. Project Recommendations Priority

| Recommendation | Priority | Responsible Team |
|---|---|---|
| Basket-building pilot | High | Retail Operations |
| Competitor investigation | High | Retail Operations |
| Pricing, promotions and availability review | High | Pricing and Merchandising |
| Stockout monitoring | Medium | Store Operations |

## 📁 14. Project Structure

Suggested GitHub repository structure:

```text
FreshMart-Retail-Basket-Analysis/
│
├── README.md
│
├── notebooks/
│   └── FreshMart_Business_Analysis
│
├── data/
│   └── Dataset_Documentation
│
├── reports/
│   └── FreshMart_Business_Analysis_Report
│
├── presentation/
│   └── FreshMart_Presentation
│
└── images/
    └── Analysis_Charts
```

*Note: This is a suggested folder structure. Update the names to match the actual files in your repository. Do not upload confidential or restricted business data.*

## 🎓 15. Skills Demonstrated

Through this project, I developed and demonstrated skills in:

- 🐍 Python programming.
- 🐼 Data cleaning and preparation.
- 🔍 Exploratory Data Analysis (EDA).
- 📊 Data visualisation.
- 📈 Business performance analysis.
- 🛒 Retail and customer behaviour analysis.
- 📦 Stockout analysis.
- 🏬 Store performance analysis.
- 📉 Trend analysis.
- 💡 Business recommendations.
- 📝 Communicating data-driven insights.

## 🏁 16. Conclusion

The FreshMart case study demonstrated how data analytics can be used to investigate business challenges and support better decision-making.

The analysis revealed that although transaction volumes increased during the second half of 2025, average basket value declined by 9.97%. Customers were also purchasing fewer items per transaction.

The decline was observed across most stores, provinces, store formats and customer loyalty groups.

Competitor activity was identified as a possible contributing factor, while the available stockout evidence was mixed.

Based on these findings, recommendations were developed to help FreshMart improve basket value, strengthen customer engagement, investigate competitor activity and monitor product availability.

This project strengthened my practical understanding of using data analytics to investigate real-world business problems and communicate meaningful recommendations.

---

## 👩‍💻 Project Author

**Toy Mogohlwane**

*Turning retail data into meaningful business insights.* 📊
