#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
01_数据预处理 — Hive + Spark 数据清洗与特征工程
技术栈: Hadoop HDFS (存储原始CSV), Hive (建表/清洗), Spark SQL (特征工程)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, isnan, isnull, count, trim, upper
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.sql.functions import initcap, round as spark_round

spark = SparkSession.builder \
    .appName("TelcoChurn_DataPreprocess") \
    .config("spark.sql.warehouse.dir", "/user/hive/warehouse") \
    .config("hive.metastore.uris", "thrift://localhost:9083") \
    .enableHiveSupport() \
    .getOrCreate()

# ============ 1. HDFS 原始数据加载 ============
print("=" * 60)
print("1. 从 HDFS 加载原始 CSV 数据")
print("=" * 60)

# 定义 Schema 确保类型正确
schema = StructType([
    StructField("customerID", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("SeniorCitizen", StringType(), True),   # 0/1
    StructField("Partner", StringType(), True),
    StructField("Dependents", StringType(), True),
    StructField("tenure", IntegerType(), True),
    StructField("PhoneService", StringType(), True),
    StructField("MultipleLines", StringType(), True),
    StructField("InternetService", StringType(), True),
    StructField("OnlineSecurity", StringType(), True),
    StructField("OnlineBackup", StringType(), True),
    StructField("DeviceProtection", StringType(), True),
    StructField("TechSupport", StringType(), True),
    StructField("StreamingTV", StringType(), True),
    StructField("StreamingMovies", StringType(), True),
    StructField("Contract", StringType(), True),
    StructField("PaperlessBilling", StringType(), True),
    StructField("PaymentMethod", StringType(), True),
    StructField("MonthlyCharges", DoubleType(), True),
    StructField("TotalCharges", DoubleType(), True),
    StructField("Churn", StringType(), True),
])

# 从 HDFS 读取原始 CSV
# 先上传到 HDFS: hdfs dfs -put WA_Fn-UseC_-Telco-Customer-Churn.csv /user/hadoop/telco-raw/
# 如果文件在本地, 也可以用 spark.read.csv("file:///path/to/data.csv", ...)
raw_df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .schema(schema) \
    .load("hdfs://localhost:9000/user/hadoop/telco-raw/WA_Fn-UseC_-Telco-Customer-Churn.csv")

print(f"原始数据总量: {raw_df.count()} 条")
raw_df.printSchema()
raw_df.show(5)

# ============ 2. Hive 建表 ============
print("\n" + "=" * 60)
print("2. Hive 建表 — 创建原始数据和清洗后数据表")
print("=" * 60)

spark.sql("DROP TABLE IF EXISTS telco_raw")
spark.sql("DROP TABLE IF EXISTS telco_cleaned")

# 创建原始数据 Hive 外部表（指向 HDFS 路径）
spark.sql("""
    CREATE EXTERNAL TABLE telco_raw (
        customerID STRING,
        gender STRING,
        SeniorCitizen STRING,
        Partner STRING,
        Dependents STRING,
        tenure INT,
        PhoneService STRING,
        MultipleLines STRING,
        InternetService STRING,
        OnlineSecurity STRING,
        OnlineBackup STRING,
        DeviceProtection STRING,
        TechSupport STRING,
        StreamingTV STRING,
        StreamingMovies STRING,
        Contract STRING,
        PaperlessBilling STRING,
        PaymentMethod STRING,
        MonthlyCharges DOUBLE,
        TotalCharges DOUBLE,
        Churn STRING
    )
    ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
        "separatorChar" = ",",
        "quoteChar" = "\""
    )
    STORED AS TEXTFILE
    LOCATION '/user/hadoop/telco-raw/'
    TBLPROPERTIES ("skip.header.line.count" = "1")
""")
print("✓ 原始数据 Hive 外部表创建成功: telco_raw")

# ============ 3. 数据清洗与预处理 ============
print("\n" + "=" * 60)
print("3. 数据清洗与预处理")
print("=" * 60)

# 3.1 检查缺失值
print("\n--- 3.1 缺失值检查 ---")
missing_check = raw_df.select([
    count(when(isnan(c) | col(c).isNull(), c)).alias(c)
    for c in raw_df.columns if c != "customerID"
])
missing_check.show()

# 3.2 TotalCharges 类型处理: 遇到空字符串转为 0.0
print("\n--- 3.2 TotalCharges 空值处理 ---")
raw_df = raw_df.withColumn(
    "TotalCharges",
    when(col("TotalCharges").isNull() | (col("TotalCharges") == ""), 0.0)
    .otherwise(col("TotalCharges").cast("double"))
)

# 3.3 字段标准化
print("\n--- 3.3 字段标准化 ---")
cleaned_df = raw_df \
    .withColumn("SeniorCitizen", when(col("SeniorCitizen") == "1", "Yes").otherwise("No")) \
    .withColumn("gender", initcap(col("gender"))) \
    .withColumn("Contract", initcap(col("Contract")))

# 3.4 新增特征列
print("\n--- 3.4 新增特征列 ---")

feature_df = cleaned_df \
    .withColumn("IsSenior", when(col("SeniorCitizen") == "Yes", 1).otherwise(0)) \
    .withColumn("HasPartner", when(col("Partner") == "Yes", 1).otherwise(0)) \
    .withColumn("HasDependents", when(col("Dependents") == "Yes", 1).otherwise(0)) \
    .withColumn("HasPhoneService", when(col("PhoneService") == "Yes", 1).otherwise(0)) \
    .withColumn("HasInternetService", when(col("InternetService") == "No", 0).otherwise(1)) \
    .withColumn("IsPaperlessBilling", when(col("PaperlessBilling") == "Yes", 1).otherwise(0)) \
    .withColumn("ContractType",
        when(col("Contract") == "Month-to-month", 0)
        .when(col("Contract") == "One year", 1)
        .otherwise(2)) \
    .withColumn("MonthlyChargesBucket",
        when(col("MonthlyCharges") < 30, "Low")
        .when(col("MonthlyChargies") < 80, "Medium")
        .otherwise("High"))

# 3.5 过滤异常数据
print("\n--- 3.5 数据过滤 ---")
# tenure 应在 0-72 之间, 月费应为正数
valid_df = feature_df.filter(
    (col("tenure") >= 0) & (col("tenure") <= 72) &
    (col("MonthlyCharges") > 0)
)

print(f"清洗后数据量: {valid_df.count()} 条")

# ============ 4. 写入 Hive 清洗表 ============
print("\n" + "=" * 60)
print("4. 写入 Hive 清洗表")
print("=" * 60)

# 注册为临时视图
valid_df.createOrReplaceTempView("telco_temp_cleaned")

# 用 Spark SQL 写入 Hive 表
spark.sql("""
    CREATE TABLE telco_cleaned
    STORED AS PARQUET
    AS
    SELECT
        customerID, gender, SeniorCitizen, Partner, Dependents,
        tenure, PhoneService, MultipleLines, InternetService,
        OnlineSecurity, OnlineBackup, DeviceProtection, TechSupport,
        StreamingTV, StreamingMovies, Contract, PaperlessBilling,
        PaymentMethod, MonthlyCharges, TotalCharges, Churn,
        IsSenior, HasPartner, HasDependents, HasPhoneService,
        HasInternetService, IsPaperlessBilling, ContractType
    FROM telco_temp_cleaned
""")

print("✓ Hive 清洗表创建成功: telco_cleaned")

# 验证
print("\n--- Hive 表验证 ---")
for table in ["telco_raw", "telco_cleaned"]:
    spark.sql(f"SELECT COUNT(*) as cnt FROM {table}").show()
    spark.sql(f"SELECT * FROM {table} LIMIT 3").show()

print("\n数据预处理完成！")
print("   Hive 表: telco_raw (原始数据)")
print("   Hive 表: telco_cleaned (清洗后数据 + 特征工程)")
