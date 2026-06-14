#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
02_Spark SQL 数据分析 — 从多个维度分析用户流失原因
技术栈: Spark SQL + Hive
分析维度: 产品本身、用户属性、使用行为和消费行为
"""

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TelcoChurn_SQLAnalysis") \
    .config("hive.metastore.uris", "thrift://localhost:9083") \
    .enableHiveSupport() \
    .getOrCreate()

# 从 Hive 加载清洗数据
df = spark.table("telco_cleaned")
df.createOrReplaceTempView("telco")

print("=" * 70)
print("维度一：产品本身——不同服务与套餐对流失的影响")
print("=" * 70)

# 1.1 整体流失率
spark.sql("""
    SELECT
        COUNT(*) AS total_customers,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
""").show()

# 1.2 不同类型合同 vs 流失率
spark.sql("""
    SELECT
        Contract,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY Contract
    ORDER BY churn_rate DESC
""").show()

# 1.3 互联网服务类型 vs 流失率
spark.sql("""
    SELECT
        InternetService,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY InternetService
    ORDER BY churn_rate DESC
""").show()

# 1.4 各项增值服务 vs 流失率
service_features = ['OnlineSecurity', 'OnlineBackup', 'DeviceProtection',
                    'TechSupport', 'StreamingTV', 'StreamingMovies']

for svc in service_features:
    spark.sql(f"""
        SELECT
            '{svc}' AS service,
            {svc},
            COUNT(*) AS total,
            SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
            ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
        FROM telco
        GROUP BY {svc}
        ORDER BY churn_rate DESC
    """).show()

# 1.5 付款方式 vs 流失率
spark.sql("""
    SELECT
        PaymentMethod,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY PaymentMethod
    ORDER BY churn_rate DESC
""").show()

# 1.6 电子账单 vs 流失率
spark.sql("""
    SELECT
        PaperlessBilling,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY PaperlessBilling
    ORDER BY churn_rate DESC
""").show()

print("\n" + "=" * 70)
print("维度二：用户属性——人口统计学特征与流失")
print("=" * 70)

# 2.1 性别 vs 流失率
spark.sql("""
    SELECT
        gender,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY gender
    ORDER BY churn_rate DESC
""").show()

# 2.2 是否老年用户 vs 流失率
spark.sql("""
    SELECT
        SeniorCitizen,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY SeniorCitizen
    ORDER BY churn_rate DESC
""").show()

# 2.3 是否有伴侣/亲属 vs 流失率
for col_name in ['Partner', 'Dependents']:
    spark.sql(f"""
        SELECT
            '{col_name}' AS feature,
            {col_name},
            COUNT(*) AS total,
            SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
            ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
        FROM telco
        GROUP BY {col_name}
        ORDER BY churn_rate DESC
    """).show()

print("\n" + "=" * 70)
print("维度三：使用行为与消费行为——客户黏性与流失")
print("=" * 70)

# 3.1 在网时长分段 vs 流失率
spark.sql("""
    SELECT
        CASE
            WHEN tenure <= 12 THEN '0-12个月'
            WHEN tenure <= 24 THEN '13-24个月'
            WHEN tenure <= 48 THEN '25-48个月'
            ELSE '48个月以上'
        END AS tenure_group,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY tenure_group
    ORDER BY churn_rate DESC
""").show()

# 3.2 月费用分段 vs 流失率
spark.sql("""
    SELECT
        CASE
            WHEN MonthlyCharges < 30 THEN '低 (<$30)'
            WHEN MonthlyCharges < 60 THEN '中 ($30-$60)'
            WHEN MonthlyCharges < 90 THEN '高 ($60-$90)'
            ELSE '极高 (>=$90)'
        END AS charge_group,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY charge_group
    ORDER BY churn_rate DESC
""").show()

# 3.3 总费用分段 vs 流失率
spark.sql("""
    SELECT
        CASE
            WHEN TotalCharges = 0 THEN '新用户(0)'
            WHEN TotalCharges < 1000 THEN '低 (<$1000)'
            WHEN TotalCharges < 3000 THEN '中 ($1000-$3000)'
            ELSE '高 (>=$3000)'
        END AS total_charge_group,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY total_charge_group
    ORDER BY churn_rate DESC
""").show()

# 3.4 签约服务数量 vs 流失率（体现客户黏性）
spark.sql("""
    SELECT
        services_count,
        COUNT(*) AS total,
        SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) AS churned,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM (
        SELECT
            Churn,
            (CASE WHEN PhoneService = 'Yes' THEN 1 ELSE 0 END +
             CASE WHEN MultipleLines = 'Yes' THEN 1 ELSE 0 END +
             CASE WHEN InternetService != 'No' THEN 1 ELSE 0 END +
             CASE WHEN OnlineSecurity = 'Yes' THEN 1 ELSE 0 END +
             CASE WHEN OnlineBackup = 'Yes' THEN 1 ELSE 0 END +
             CASE WHEN DeviceProtection = 'Yes' THEN 1 ELSE 0 END +
             CASE WHEN TechSupport = 'Yes' THEN 1 ELSE 0 END +
             CASE WHEN StreamingTV = 'Yes' THEN 1 ELSE 0 END +
             CASE WHEN StreamingMovies = 'Yes' THEN 1 ELSE 0 END
            ) AS services_count
        FROM telco
    )
    GROUP BY services_count
    ORDER BY services_count
""").show()

# 3.5 综合多维分析：流失用户画像
spark.sql("""
    SELECT
        Contract,
        InternetService,
        SeniorCitizen,
        ROUND(AVG(MonthlyCharges), 2) AS avg_monthly_charges,
        ROUND(AVG(tenure), 1) AS avg_tenure,
        COUNT(*) AS total,
        ROUND(SUM(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS churn_rate
    FROM telco
    GROUP BY Contract, InternetService, SeniorCitizen
    HAVING COUNT(*) >= 30
    ORDER BY churn_rate DESC
    LIMIT 10
""").show()

# 3.6 流失客户的典型特征（高频流失组合）
spark.sql("""
    SELECT
        Contract,
        PaperlessBilling,
        PaymentMethod,
        ROUND(AVG(MonthlyCharges), 2) AS avg_monthly,
        ROUND(AVG(tenure), 1) AS avg_tenure,
        COUNT(*) AS churned_count
    FROM telco
    WHERE Churn = 'Yes'
    GROUP BY Contract, PaperlessBilling, PaymentMethod
    ORDER BY churned_count DESC
    LIMIT 10
""").show()

print("\nSpark SQL 多维度数据分析完成！")
print("   结果已输出到控制台，用于后续可视化")
