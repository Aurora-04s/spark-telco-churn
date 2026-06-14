#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
07_模拟数据流生成器 — 向 Kafka 发送模拟客户数据
用于配合 04_spark_streaming.py 进行实时流处理演示
"""

import json
import random
import time
from datetime import datetime

try:
    from kafka import KafkaProducer
except ImportError:
    print("请先安装 kafka-python: pip3 install kafka-python --user")
    exit(1)

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "telco-churn-streaming"

# 模拟客户数据池 (基于真实数据集特征分布)
genders = ["Male", "Female"]
senior_citizen = ["0", "1"]
partner = ["Yes", "No"]
dependents = ["Yes", "No"]
phone_service = ["Yes", "No"]
multiple_lines = ["Yes", "No", "No phone service"]
internet_service = ["DSL", "Fiber optic", "No"]
online_security = ["Yes", "No", "No internet service"]
online_backup = ["Yes", "No", "No internet service"]
device_protection = ["Yes", "No", "No internet service"]
tech_support = ["Yes", "No", "No internet service"]
streaming_tv = ["Yes", "No", "No internet service"]
streaming_movies = ["Yes", "No", "No internet service"]
contracts = ["Month-to-month", "One year", "Two year"]
paperless = ["Yes", "No"]
payments = ["Electronic check", "Mailed check", "Bank transfer (automatic)", "Credit card (automatic)"]

def generate_customer(customer_id):
    """生成一条模拟客户数据"""
    has_internet = random.choice([True, True, False])  # ~70% 有互联网
    internet_type = random.choice(["DSL", "Fiber optic"])

    no_internet_option = "No" if not has_internet else None
    internet_service_val = internet_type if has_internet else "No"

    # 月费分布: 有光纤更贵
    if internet_type == "Fiber optic":
        monthly = round(random.uniform(60, 120), 2)
    elif internet_type == "DSL":
        monthly = round(random.uniform(25, 70), 2)
    else:
        monthly = round(random.uniform(18, 40), 2)

    return {
        "customerID": customer_id,
        "gender": random.choice(genders),
        "SeniorCitizen": random.choices(senior_citizen, weights=[0.84, 0.16])[0],
        "Partner": random.choice(partner),
        "Dependents": random.choices(dependents, weights=[0.7, 0.3])[0],
        "tenure": random.randint(0, 72),
        "PhoneService": random.choices(phone_service, weights=[0.9, 0.1])[0],
        "MultipleLines": random.choice(multiple_lines),
        "InternetService": internet_service_val,
        "OnlineSecurity": random.choice(online_security),
        "OnlineBackup": random.choice(online_backup),
        "DeviceProtection": random.choice(device_protection),
        "TechSupport": random.choice(tech_support),
        "StreamingTV": random.choice(streaming_tv),
        "StreamingMovies": random.choice(streaming_movies),
        "Contract": random.choices(contracts, weights=[0.55, 0.25, 0.20])[0],
        "PaperlessBilling": random.choice(paperless),
        "PaymentMethod": random.choices(payments, weights=[0.34, 0.25, 0.21, 0.20])[0],
        "MonthlyCharges": monthly,
        "TotalCharges": round(monthly * random.uniform(1, 72), 2),
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='1'
    )

    print("=" * 60)
    print("电信客户数据流模拟器")
    print("=" * 60)
    print(f"Kafka Broker: {KAFKA_BOOTSTRAP}")
    print(f"Topic: {TOPIC}")
    print()
    print("开始发送模拟数据 (按 Ctrl+C 停止)...")
    print()

    customer_counter = 10000  # 从10000开始避免冲突

    while True:
        try:
            # 每次发送 1-5 条客户数据
            batch_size = random.randint(1, 5)
            for _ in range(batch_size):
                customer_counter += 1
                record = generate_customer(f"CUST-{customer_counter:05d}")
                producer.send(TOPIC, value=record)
                print(f"[{datetime.now().strftime('%H:%M:%S')}] 发送: {record['customerID']}")
                time.sleep(0.1)

            producer.flush()
            # 每批间隔 3-8 秒 (模拟不规律到达)
            time.sleep(random.uniform(3, 8))

        except KeyboardInterrupt:
            print("\n\n停止数据流发送...")
            break
        except Exception as e:
            print(f"错误: {e}")
            time.sleep(5)

    producer.close()
    print("数据流模拟器已停止")

if __name__ == "__main__":
    main()
