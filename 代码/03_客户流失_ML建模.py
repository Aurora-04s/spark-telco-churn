#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
03_Spark MLlib 机器学习 — 客户流失预测模型
技术栈: Spark MLlib
算法: 逻辑回归 (Logistic Regression) + 随机森林 (Random Forest) + 评估
"""

from pyspark.sql import SparkSession
from pyspark.ml.feature import StringIndexer, VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml import Pipeline
from pyspark.sql.functions import col, when

spark = SparkSession.builder \
    .appName("TelcoChurn_MLlib") \
    .config("hive.metastore.uris", "thrift://localhost:9083") \
    .enableHiveSupport() \
    .getOrCreate()

# 加载清洗数据
df = spark.table("telco_cleaned")
print(f"原始数据量: {df.count()}")

# ============ 1. 特征工程 ============
print("\n" + "=" * 60)
print("1. 特征工程")
print("=" * 60)

# 选择数值特征和编码后的分类特征
categorical_cols = ['gender', 'MultipleLines', 'InternetService', 'OnlineSecurity',
                    'OnlineBackup', 'DeviceProtection', 'TechSupport',
                    'StreamingTV', 'StreamingMovies', 'Contract',
                    'PaperlessBilling', 'PaymentMethod']

numeric_cols = ['tenure', 'MonthlyCharges', 'TotalCharges',
               'IsSenior', 'HasPartner', 'HasDependents',
               'HasPhoneService', 'HasInternetService', 'IsPaperlessBilling']

# 对分类变量进行 StringIndexer 编码
indexers = [StringIndexer(inputCol=c, outputCol=c+"_idx", handleInvalid="keep")
            for c in categorical_cols]

# 特征列名称
feature_cols = [c+"_idx" for c in categorical_cols] + numeric_cols

# 标签编码
label_indexer = StringIndexer(inputCol="Churn", outputCol="label", handleInvalid="keep")

# 特征向量组合
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features_unscaled")

# 特征标准化
scaler = StandardScaler(inputCol="features_unscaled", outputCol="features",
                        withStd=True, withMean=True)

# ============ 2. 构建 Pipeline ============
print("\n" + "=" * 60)
print("2. 构建 ML Pipeline")
print("=" * 60)

# 分割数据集
train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
print(f"训练集: {train_df.count()} 条, 测试集: {test_df.count()} 条")

# ============ 3. 逻辑回归模型 ============
print("\n" + "=" * 60)
print("3. 逻辑回归 (Logistic Regression)")
print("=" * 60)

lr = LogisticRegression(featuresCol="features", labelCol="label",
                        maxIter=100, regParam=0.01)

lr_pipeline = Pipeline(stages=indexers + [label_indexer, assembler, scaler, lr])
lr_model = lr_pipeline.fit(train_df)
lr_predictions = lr_model.transform(test_df)

# 评估逻辑回归
lr_evaluator_auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
lr_auc = lr_evaluator_auc.evaluate(lr_predictions)

lr_evaluator_pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")
lr_pr = lr_evaluator_pr.evaluate(lr_predictions)

lr_evaluator_acc = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy")
lr_acc = lr_evaluator_acc.evaluate(lr_predictions)

print(f"逻辑回归 AUC (ROC):      {lr_auc:.4f}")
print(f"逻辑回归 AUC (PR):       {lr_pr:.4f}")
print(f"逻辑回归 准确率:         {lr_acc:.4f}")

# ============ 4. 随机森林模型 ============
print("\n" + "=" * 60)
print("4. 随机森林 (Random Forest)")
print("=" * 60)

rf = RandomForestClassifier(featuresCol="features", labelCol="label",
                            numTrees=100, maxDepth=10, seed=42)

rf_pipeline = Pipeline(stages=indexers + [label_indexer, assembler, scaler, rf])
rf_model = rf_pipeline.fit(train_df)
rf_predictions = rf_model.transform(test_df)

# 评估随机森林
rf_auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(rf_predictions)
rf_pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(rf_predictions)
rf_acc = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy").evaluate(rf_predictions)

print(f"随机森林 AUC (ROC):      {rf_auc:.4f}")
print(f"随机森林 AUC (PR):       {rf_pr:.4f}")
print(f"随机森林 准确率:         {rf_acc:.4f}")

# 模型对比
print("\n" + "=" * 60)
print("5. 模型对比结论")
print("=" * 60)
print(f"""
模型对比:
┌──────────────────┬────────────┬────────────┐
│     指标         │ 逻辑回归   │ 随机森林   │
├──────────────────┼────────────┼────────────┤
│ ROC AUC          │ {lr_auc:.4f}      │ {rf_auc:.4f}      │
│ PR AUC           │ {lr_pr:.4f}      │ {rf_pr:.4f}      │
│ 准确率 (Accuracy)│ {lr_acc:.4f}      │ {rf_acc:.4f}      │
└──────────────────┴────────────┴────────────┘
""")

# 随机森林特征重要性
rf_stages = rf_model.stages
for stage in rf_stages:
    if hasattr(stage, 'featureImportances'):
        importances = stage.featureImportances
        # 获取特征名
        idx_to_feature = {i: name for i, name in enumerate(feature_cols)}
        print("\n特征重要性 Top 10:")
        sorted_features = sorted(
            [(idx_to_feature[i], imp) for i, imp in enumerate(importances)],
            key=lambda x: x[1], reverse=True
        )
        for name, imp in sorted_features[:10]:
            print(f"  {name:<30s} {imp:.4f}")

# ============ 6. 保存最佳模型 ============
print("\n" + "=" * 60)
print("6. 保存最佳模型")
print("=" * 60)

# 选择性能更好的模型保存
if rf_auc >= lr_auc:
    best_model = rf_model
    best_name = "RandomForest"
else:
    best_model = lr_model
    best_name = "LogisticRegression"

model_path = f"hdfs://localhost:9000/user/hadoop/models/telco_churn_{best_name}"
best_model.write().overwrite().save(model_path)
print(f"✓ 最佳模型 ({best_name}) 已保存至: {model_path}")

print("\nSpark MLlib 流失预测完成!")
