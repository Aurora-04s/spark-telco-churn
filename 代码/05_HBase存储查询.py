#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
05_HBase 操作 — 离线画像与实时数据融合查询
技术栈: HBase + HappyBase (Thrift)
功能: 存储用户离线流失画像 + 实时预测结果, 支持低延迟查询
"""

import happybase
import json
from datetime import datetime

# ============ 1. HBase 连接 ============
print("=" * 60)
print("HBase 操作 — 用户流失画像与实时数据融合")
print("=" * 60)

HBASE_HOST = "localhost"
HBASE_PORT = 9090

try:
    connection = happybase.Connection(HBASE_HOST, HBASE_PORT)
    print(f"✓ 连接 HBase 成功: {HBASE_HOST}:{HBASE_PORT}")
except Exception as e:
    print(f"⚠ 连接 HBase 失败: {e}")
    print("  请确保 HBase 已启动: start-hbase.sh")
    print("  并确保 HBase Thrift 服务已启动: hbase thrift start")
    exit(1)

# ============ 2. 创建 HBase 表 ============
print("\n" + "=" * 60)
print("2. 创建 HBase 表结构")
print("=" * 60)

# 表1: 用户画像表 (离线历史数据)
TABLE_PROFILE = "telco_customer_profile"
# 表2: 实时预测结果表 (在线数据)
TABLE_PREDICTION = "telco_prediction_realtime"

# 列族设计
# profile 表: cf=profile (基本信息), cf=services (服务信息), cf=billing (账单信息)
# prediction 表: cf=prediction (预测结果), cf=alert (预警信息)

tables_to_create = [
    (TABLE_PROFILE, ["profile", "services", "billing"]),
    (TABLE_PREDICTION, ["prediction", "alert"])
]

existing_tables = connection.tables()

for table_name, families in tables_to_create:
    table_name_bytes = table_name.encode()
    if table_name_bytes not in existing_tables:
        connection.create_table(
            table_name,
            {f: dict(max_versions=3) for f in families}
        )
        print(f"✓ 创建表: {table_name}")
    else:
        print(f"  {table_name} 已存在, 跳过创建")

# ============ 3. 批量导入离线数据 (模拟) ============
print("\n" + "=" * 60)
print("3. 批量导入用户离线画像到 HBase")
print("   (实际生产中从 Hive 批量倒入 HBase)")
print("=" * 60)

profile_table = connection.table(TABLE_PROFILE)

# 模拟批量插入: 从 Hive 查询用户画像数据
# 实际应用中使用 Spark 批量读取 Hive 表后写入 HBase
sample_customers = [
    {
        "rowkey": "CUST001",
        "profile:gender": "Male",
        "profile:age_group": "Senior",
        "profile:partner": "Yes",
        "profile:dependents": "No",
        "profile:tenure": "2",
        "services:internet": "Fiber optic",
        "services:phone": "Yes",
        "services:online_security": "No",
        "services:tech_support": "No",
        "services:streaming_tv": "Yes",
        "billing:contract": "Month-to-month",
        "billing:payment_method": "Electronic check",
        "billing:paperless": "Yes",
        "billing:monthly_charges": "89.99",
        "billing:total_charges": "179.98",
        "billing:churn_label": "Yes"   # 历史标签
    },
    {
        "rowkey": "CUST002",
        "profile:gender": "Female",
        "profile:age_group": "Non-Senior",
        "profile:partner": "Yes",
        "profile:dependents": "Yes",
        "profile:tenure": "36",
        "services:internet": "DSL",
        "services:phone": "Yes",
        "services:online_security": "Yes",
        "services:tech_support": "Yes",
        "services:streaming_tv": "No",
        "billing:contract": "Two year",
        "billing:payment_method": "Bank transfer",
        "billing:paperless": "No",
        "billing:monthly_charges": "55.50",
        "billing:total_charges": "1998.00",
        "billing:churn_label": "No"
    },
    {
        "rowkey": "CUST003",
        "profile:gender": "Female",
        "profile:age_group": "Non-Senior",
        "profile:partner": "No",
        "profile:dependents": "No",
        "profile:tenure": "8",
        "services:internet": "Fiber optic",
        "services:phone": "No",
        "services:online_security": "No",
        "services:tech_support": "No",
        "services:streaming_tv": "No",
        "billing:contract": "Month-to-month",
        "billing:payment_method": "Electronic check",
        "billing:paperless": "Yes",
        "billing:monthly_charges": "95.00",
        "billing:total_charges": "760.00",
        "billing:churn_label": "Yes"
    }
]

for cust in sample_customers:
    rowkey = cust.pop("rowkey")
    profile_table.put(rowkey.encode(), cust)
    print(f"  插入: {rowkey}")

print(f"\n✓ 已导入 {len(sample_customers)} 条用户画像数据")

# ============ 4. 模拟实时预测结果写入 ============
print("\n" + "=" * 60)
print("4. 模拟实时预测结果写入 HBase")
print("   (实际由 Spark Streaming 持续写入)")
print("=" * 60)

pred_table = connection.table(TABLE_PREDICTION)

# 模拟实时预测结果
realtime_predictions = [
    {"rowkey": "CUST003",
     "prediction:risk_score": "0.92",
     "prediction:churn_prediction": "1",
     "prediction:prediction_time": datetime.now().isoformat(),
     "alert:alert_level": "high",
     "alert:alert_message": "高流失风险客户，建议立即联系"},
    {"rowkey": "CUST001",
     "prediction:risk_score": "0.78",
     "prediction:churn_prediction": "1",
     "prediction:prediction_time": datetime.now().isoformat(),
     "alert:alert_level": "medium",
     "alert:alert_message": "中度流失风险，建议推送优惠"},
    {"rowkey": "CUST002",
     "prediction:risk_score": "0.12",
     "prediction:churn_prediction": "0",
     "prediction:prediction_time": datetime.now().isoformat(),
     "alert:alert_level": "low",
     "alert:alert_message": "低流失风险，保持现有服务"},
]

for pred in realtime_predictions:
    rowkey = pred.pop("rowkey")
    pred_table.put(rowkey.encode(), pred)
    print(f"  写入预测: {rowkey}")

# ============ 5. 查询示例 ============
print("\n" + "=" * 60)
print("5. HBase 查询示例 — 融合离线画像 + 实时预测")
print("=" * 60)

# 5.1 查询单个用户完整信息 (毫秒级响应)
print("\n--- 5.1 查询 CUST003 完整信息 (离线画像 + 实时预测) ---")
cust_profile = dict(profile_table.row(b"CUST003"))
cust_pred = dict(pred_table.row(b"CUST003"))

print("【离线画像】")
for key, value in sorted(cust_profile.items()):
    print(f"  {key.decode()}: {value.decode()}")

print("\n【实时预测】")
for key, value in sorted(cust_pred.items()):
    print(f"  {key.decode()}: {value.decode()}")

# 5.2 扫描高流失风险用户
print("\n--- 5.2 扫描高流失风险预警客户 ---")
for key, data in pred_table.scan(filter="SingleColumnValueFilter('alert','alert_level',=,'binary:high')"):
    cust_id = key.decode()
    profile = dict(profile_table.row(key))
    print(f"⚠ 高危客户: {cust_id}")
    print(f"   合同类型: {profile.get(b'billing:contract', b'?').decode()}")
    print(f"   月费用: ${profile.get(b'billing:monthly_charges', b'?').decode()}")
    risk = data.get(b'prediction:risk_score', b'?').decode()
    print(f"   流失风险分: {risk}")
    print()

# 5.3 统计预测结果
print("--- 5.3 实时预测统计 ---")
total = 0
high_risk = 0
for key, data in pred_table.scan():
    total += 1
    if b'alert:alert_level' in data and data[b'alert:alert_level'] == b'high':
        high_risk += 1

print(f"  总预测记录: {total}")
print(f"  高风险客户: {high_risk}")
print(f"  高风险占比: {high_risk/total*100:.1f}%" if total > 0 else "  无数据")

# ============ 6. 清理 ============
connection.close()
print("\nHBase 操作完成!")
print("   表结构:")
print(f"     - {TABLE_PROFILE}: 用户离线画像")
print(f"     - {TABLE_PREDICTION}: 实时预测结果")
print("   可用查詢: get 'telco_customer_profile', 'CUST001'")
print("             scan 'telco_prediction_realtime', {FILTER => \"...\"}")
