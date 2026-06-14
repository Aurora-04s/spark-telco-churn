#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
04_Spark Structured Streaming — 模拟实时流失预测
技术栈: Spark Structured Streaming + Kafka
功能: 模拟实时客户数据流, 使用训练好的模型进行实时流失预警
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, struct, to_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.ml import PipelineModel

spark = SparkSession.builder \
    .appName("TelcoChurn_Streaming") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("Spark Structured Streaming 实时流失预测")
print("=" * 60)

# ============ 1. 加载预先训练好的模型 ============
print("\n1. 加载预训练模型...")
model_path = "hdfs://localhost:9000/user/hadoop/models/telco_churn_RandomForest"

try:
    model = PipelineModel.load(model_path)
    print(f"✓ 模型加载成功: {model_path}")
except Exception:
    print("⚠ 模型文件未找到，请先运行 03_spark_ml_churn.py 训练模型")
    print("  本脚本将启动 Streaming 但必须依赖已训练模型")
    print("  退出程序...")
    exit(1)

# ============ 2. 定义数据 Schema ============
print("\n2. 定义流数据 Schema...")

streaming_schema = StructType([
    StructField("customerID", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("SeniorCitizen", StringType(), True),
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
])

# ============ 3. 从 Kafka 读取实时流 ============
print("\n3. 连接 Kafka Topic: telco-churn-streaming...")

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "telco-churn-streaming") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# 解析 JSON 格式的消息
parsed_stream = raw_stream \
    .select(from_json(col("value").cast("string"), streaming_schema).alias("data")) \
    .select("data.*")

# ============ 4. 特征工程与预测 ============
print("\n4. 应用模型进行实时预测...")

# 新增特征列
stream_with_features = parsed_stream \
    .withColumn("IsSenior", when(col("SeniorCitizen") == "1", 1).otherwise(0)) \
    .withColumn("HasPartner", when(col("Partner") == "Yes", 1).otherwise(0)) \
    .withColumn("HasDependents", when(col("Dependents") == "Yes", 1).otherwise(0)) \
    .withColumn("HasPhoneService", when(col("PhoneService") == "Yes", 1).otherwise(0)) \
    .withColumn("HasInternetService", when(col("InternetService") == "No", 0).otherwise(1)) \
    .withColumn("IsPaperlessBilling", when(col("PaperlessBilling") == "Yes", 1).otherwise(0))

# 执行预测
predictions = model.transform(stream_with_features)

# ============ 5. 输出结果 ============
print("\n5. 开始实时流处理...")
print("   (等待 Kafka 消息到来)")

# 格式化预测结果输出
output = predictions.select(
    col("customerID"),
    col("Contract"),
    col("tenure"),
    col("MonthlyCharges"),
    col("prediction"),
    col("probability")
) \
.withColumn(
    "churn_risk",
    when(col("prediction") == 1, "高流失风险 ⚠").otherwise("低流失风险 ✓")
) \
.withColumn(
    "risk_score",
    col("probability").getItem(1)  # 取预测为流失的概率
)

# 输出到控制台
query_console = output.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

# 同时输出到 HBase 用于实时查询（见 05_hbase_operation.py）
query_hbase = output.select(
    col("customerID").alias("rowkey"),
    to_json(struct([output[c].alias(c) for c in output.columns])).alias("value")
).writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "telco-churn-results") \
    .option("checkpointLocation", "hdfs://localhost:9000/user/hadoop/checkpoint/streaming") \
    .trigger(processingTime="10 seconds") \
    .start()

print("\n" + "=" * 60)
print("Streaming 实时流失预测已启动!")
print("  控制台输出: query_console")
print("  HBase 输出: query_hbase (通过 Kafka -> HBase)")
print("  等待流数据...")
print("=" * 60)

# 等待终止
query_console.awaitTermination()
