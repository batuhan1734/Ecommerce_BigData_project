# E-commerce Big Data Analysis with Spark, Hive, and ML

This project analyzes a multi-category e-commerce dataset (~5GB) using Apache Spark and Hive on Google Cloud Dataproc. It includes data processing, exploratory analysis, and machine learning using PySpark.

## Dataset

- Source: [E-Commerce Behavior Data from Multi Category Store on Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)
- File used: `2019-Oct.csv`

## Tools and Technologies

- Google Cloud Platform (GCP) – Dataproc Cluster (Spark + Hive)
- Apache Spark (PySpark)
- HiveQL (via Dataproc)
- Google Cloud Storage (GCS)
- Python + scikit-learn (for ML visualization)
- Google Colab (for post-processing and export)
- GitHub

## Project Structure

| File Name               | Description                                                                 |
|-------------------------|-----------------------------------------------------------------------------|
| `spark_only.py`         | Spark-based data processing and visual analysis                             |
| `hive_only.py`          | HiveQL queries and summary statistics                                       |
| `ML_RF_Final.py`        | Baseline Random Forest with basic feature engineering                       |
| `ML_RF_Improved.py`     | 30-minute session purchase forecast with chronological evaluation   |
| `Big_Data_Visiualize.ipynb`| ROC curve, Confusion Matrix, and metrics visualization                      |
---


## Machine Learning

The historical baseline classifies the current event. Its previously reported accuracy (~0.65) and ROC AUC (~0.69) do not evaluate the forward-looking task.

The revised script scores each view or cart using its price, event type and calendar features. A positive label means the same session records a purchase strictly after that event and within 30 minutes. Several events can precede one purchase. The final seven days form the test period, preserving the observed class proportions. Rows with incomplete follow-up and training rows whose labels reach the test period are excluded. The script prints test prevalence, ROC AUC, PR AUC and confusion counts. Revised scores require a fresh run.

## How to Run

### If using GCP:
1. Upload `.py` files to a GCS bucket
2. SSH into your Dataproc cluster
3. For the forecast run `spark-submit ML_RF_Improved.py` with `ECOMMERCE_CSV` set to the input URI. For the historical scripts run: `exec(open("your_script.py").read())`

### Locally or on Colab (for ML visualization only):
1. Open `Big_Data_Visiualize.ipynb` in Google Colab
2. Download prediction results from GCS as CSV (`predictions_output` folder)
3. Upload CSV file to Colab environment
4. The notebook computes metrics (accuracy, precision, recall, F1), plots the ROC curve, confusion matrix, and feature importance

## Requirements

- PySpark
- pandas, numpy
- matplotlib, seaborn, scikit-learn (for visualization)

## GitHub Repository

[https://github.com/batuhan1734/Ecommerce_BigData_project](https://github.com/batuhan1734/Ecommerce_BigData_project)

---

📌 *This project was developed as part of the Big Data Analytics course at BSBI.*

