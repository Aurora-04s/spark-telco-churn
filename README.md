# 电信客户流失数据分析项目 

## 一、环境准备

### 1.1 集群环境要求

| 组件 | 版本 | 说明 |
|------|------|------|
| Linux | CentOS 7+ / Ubuntu 20.04+ | 操作系统 |
| Hadoop | 2.7.x 及以上 | HDFS分布式文件系统 |
| Spark | 2.4.x 及以上 | 大数据计算引擎 |
| Hive | 2.3.x 及以上 | 数据仓库 |
| HBase | 1.4.x 及以上 | 列式数据库 |
| Kafka | 2.0.x 及以上 | 消息队列 |
| Python | 3.6+ | 脚本运行环境 |
| MySQL | 5.7+（可选） | Hive Metastore 后端 |

> **说明**：本项目可在单机伪分布式或全分布式集群上运行。如使用单机模式，请确保各组件服务均已正常启动。

### 1.2 Python 依赖库

```bash
# 安装必需的 Python 包
pip install pyspark==2.4.8
pip install happybase          # HBase Python客户端
pip install matplotlib==3.3.4  # 数据可视化
pip install seaborn==0.11.2    # 图表美化
pip install numpy==1.19.5
pip install pandas==1.1.5
pip install kafka-python==2.0.2 # Kafka客户端
pip install python-docx        # Word报告生成
pip install python-pptx        # PPT生成
```

> **注意**：pyspark 版本需与集群安装的 Spark 版本一致。matplotlib 需支持中文显示（见下文配置）。

### 1.3 配置中文显示（Matplotlib）

编辑 matplotlib 配置文件或运行时添加：

```python
import matplotlib.pyplot as plt
plt.rcParams['font.sans-serif'] = ['SimHei']  # 或 ['WenQuanYi Micro Hei']
plt.rcParams['axes.unicode_minus'] = False
```

如系统无中文字体，安装：

```bash
# Ubuntu
apt-get install fonts-wqy-microhei

# CentOS
yum install wqy-microhei-fonts
```

---

## 二、数据集准备

### 2.1 下载数据集

本项目使用 Kaggle 上的 **Telco Customer Churn** 数据集。

**下载方式一（Kaggle命令行）：**

```bash
# 安装 Kaggle CLI
pip install kaggle

# 下载数据集
kaggle datasets download blastchar/telco-customer-churn

# 解压
unzip telco-customer-churn.zip
```

**下载方式二（直接浏览器下载）：**

访问 https://www.kaggle.com/datasets/blastchar/telco-customer-churn

点击 Download 按钮，获取 `WA_Fn-UseC_-Telco-Customer-Churn.csv` 文件。

### 2.2 上传至 HDFS

将下载好的 CSV 文件上传到 HDFS：

```bash
# 在 HDFS 上创建目录
hdfs dfs -mkdir -p /user/hadoop/telco-raw/

# 上传数据集
hdfs dfs -put WA_Fn-UseC_-Telco-Customer-Churn.csv /user/hadoop/telco-raw/

# 验证上传
hdfs dfs -ls /user/hadoop/telco-raw/
```

---

## 三、启动必要服务

在运行代码前，确保以下服务均已启动：

```bash
# 1. 启动 HDFS（NameNode + DataNode）
start-dfs.sh

# 2. 启动 YARN
start-yarn.sh

# 3. 启动 Hive Metastore（如使用远程模式）
hive --service metastore &

# 4. 启动 HBase
start-hbase.sh

# 5. 启动 Kafka
zookeeper-server-start.sh config/zookeeper.properties &
kafka-server-start.sh config/server.properties &

# 验证服务状态
jps
```

预期输出应包含：`NameNode`、`DataNode`、`ResourceManager`、`NodeManager`、`HMaster`、`HRegionServer`、`QuorumPeerMain`、`Kafka` 等进程。

---

## 四、分步运行代码

所有代码文件位于项目 `src/` 目录下。按编号顺序依次执行。

### 步骤一：数据预处理（01_data_preprocess.py）

**功能：** 读取 HDFS 上的原始 CSV 数据，进行清洗、标准化、特征工程，写入 Hive 表。

```bash
cd spark-telco-churn/src/

spark-submit \
  --master yarn \
  --deploy-mode client \
  --executor-memory 2g \
  --num-executors 2 \
  01_data_preprocess.py
```

**执行结果：**
- Hive 中创建 `telco_cleaned` 表（Parquet 格式）
- 共 7043 条记录，26 个特征字段
- 缺失值已填充，字段类型已标准化

**验证：**

```bash
# 进入 Hive 命令行检查
hive -e "SELECT COUNT(*) FROM telco_cleaned;"

# 查看前5条数据
hive -e "SELECT customerID, gender, tenure, contract, churn FROM telco_cleaned LIMIT 5;"
```

### 步骤二：Spark SQL 多维度分析（02_spark_sql_analysis.py）

**功能：** 从 Hive 表中读取清洗数据，执行多维度 SQL 分析，打印流失率统计结果。

```bash
spark-submit \
  --master yarn \
  --deploy-mode client \
  --executor-memory 2g \
  --num-executors 2 \
  02_spark_sql_analysis.py
```

**分析维度：**
- 整体流失率（26.54%）
- 合同类型维度（按月/一年/两年）
- 互联网服务类型（DSL/光纤/无）
- 增值服务维度（安全/备份/设备保护/技术支持/电视/电影）
- 付款方式维度（电子支票/邮寄支票/银行转账/信用卡）
- 在网时长分段（0-12/13-24/25-48/48+个月）
- 月消费金额分段（<$30/$30-$60/$60-$90/>$90）
- 用户属性（性别/年龄/伴侣/亲属）

**执行结果：** 控制台打印各维度流失率统计表。

### 步骤三：MLlib 模型训练（03_spark_ml_churn.py）

**功能：** 构建随机森林和逻辑回归两种流失预测模型，评估性能并保存最佳模型。

```bash
spark-submit \
  --master yarn \
  --deploy-mode client \
  --executor-memory 4g \
  --num-executors 2 \
  03_spark_ml_churn.py
```

**执行结果：**
- 训练集/测试集 = 80%/20%
- 逻辑回归：ROC AUC = 0.83，准确率 = 80.2%
- 随机森林：ROC AUC = 0.85，准确率 = 80.8%
- 最佳模型（随机森林）保存至 HDFS：`hdfs:///models/rf_churn_model`
- 特征重要性排序打印

**验证：**

```bash
# 检查模型文件是否存在
hdfs dfs -ls /models/rf_churn_model/
```

### 步骤四：数据可视化（06_visualization.py）

**功能：** 使用 Matplotlib 生成 14 张分析图表，保存到 `output/` 目录。

```bash
python3 06_visualization.py
```

> 注意：此脚本使用 pandas 读取数据，请确保本地有原始 CSV 文件的副本。如文件不在本地，从 HDFS 下载：
> ```bash
> hdfs dfs -get /user/hadoop/telco-raw/WA_Fn-UseC_-Telco-Customer-Churn.csv ./
> ```

**生成的图表（14张）：**

| 文件名 | 内容 |
|--------|------|
| `01_overall_churn.png` | 整体流失率饼图 |
| `02_contract_churn.png` | 合同类型流失率柱状图 |
| `03_internet_churn.png` | 互联网类型流失率柱状图 |
| `04_services_churn.png` | 增值服务流失率对比图 |
| `05_payment_churn.png` | 付款方式流失率柱状图 |
| `06_tenure_churn.png` | 在网时长流失率折线图 |
| `07_monthly_charges_churn.png` | 月消费流失率柱状图 |
| `08_senior_churn.png` | 年龄流失率对比图 |
| `09_paperless_churn.png` | 电子账单流失率对比图 |
| `10_radar_churn_profile.png` | 流失客户雷达图 |
| `11_feature_importance.png` | 特征重要性排序图 |
| `12_roc_curve.png` | ROC 曲线图 |
| `13_architecture.png` | 系统架构图 |

### 步骤五：HBase 表创建与查询（05_hbase_operation.py）

**功能：** 创建 HBase 表，将用户画像数据和预测结果写入 HBase，测试查询功能。

```bash
python3 05_hbase_operation.py
```

**执行结果：**
- 创建 `telco_customer_profile` 表（列族：profile, services, billing）
- 创建 `telco_prediction_realtime` 表（列族：prediction, alert）
- 批量写入用户画像数据
- 测试单行查询和范围扫描

**验证：**

```bash
# 进入 HBase Shell
hbase shell

# 查看表列表
list

# 查看用户画像数据
scan 'telco_customer_profile', LIMIT=>5

# 查看预测结果
scan 'telco_prediction_realtime', LIMIT=>5
```

### 步骤六：数据流模拟器（07_data_stream_simulator.py，可选）

**功能：** 模拟实时客户数据流，向 Kafka 发送客户事件消息。

```bash
# 先创建 Kafka 主题
kafka-topics.sh --create --topic customer-events \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1

# 运行模拟器
python3 07_data_stream_simulator.py
```

### 步骤七：Streaming 实时预测（04_spark_streaming.py）

**功能：** 启动 Spark Structured Streaming 任务，消费 Kafka 实时数据流，调用预训练模型进行流失概率预测。

```bash
spark-submit \
  --master yarn \
  --deploy-mode client \
  --executor-memory 4g \
  --num-executors 2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.8 \
  04_spark_streaming.py
```

**执行结果：**
- 每 10 秒触发一次微批次处理
- 每条客户数据经过特征工程管道后调用模型预测
- 输出客户ID、流失概率、风险等级和时间戳
- 高风险客户（概率 > 0.5）实时标红输出

---

## 五、生成最终文档

### 5.1 生成 Word 报告

```bash
python3 gen_report.py
```

输出文件：`report/电信客户流失数据分析报告.docx`

### 5.2 生成 PPT

```bash
python3 gen_ppt.py
```

输出文件：`ppt/电信客户流失分析PPT.pptx`

---

## 六、项目目录结构

运行完成后，项目目录结构如下：

```
spark-telco-churn/
│
├── data/
│   └── WA_Fn-UseC_-Telco-Customer-Churn.csv    # 原始数据集
│
├── src/
│   ├── 01_data_preprocess.py                     # 数据预处理
│   ├── 02_spark_sql_analysis.py                  # Spark SQL分析
│   ├── 03_spark_ml_churn.py                      # MLlib模型训练
│   ├── 04_spark_streaming.py                     # Streaming实时预警
│   ├── 05_hbase_operation.py                     # HBase操作
│   ├── 06_visualization.py                       # 数据可视化
│   ├── 07_data_stream_simulator.py               # 数据流模拟器
│   ├── gen_report.py                             # 生成Word报告
│   └── gen_ppt.py                                # 生成PPT
│
├── output/                                       # 图表输出
│   ├── 01_overall_churn.png ~ 13_architecture.png
│
├── report/                                       # 分析报告
│   └── 电信客户流失数据分析报告.docx
│
├── ppt/                                          # 答辩PPT
│   └── 电信客户流失分析PPT.pptx
│
└── README.txt                                    # 项目说明
```

---

## 七、常见问题

### Q1：Hive 表创建失败

检查 Hive Metastore 服务是否启动：

```bash
hive --service metastore &
```

### Q2：Spark 无法读取 Hive 表

确保 `spark-submit` 命令包含 Hive 支持配置：

```bash
spark-submit --conf spark.sql.warehouse.dir=/user/hive/warehouse ...
```

### Q3：HBase 连接被拒绝

确保 HBase Thrift Server 已启动：

```bash
hbase thrift start &
```

### Q4：Kafka 主题不存在

```bash
kafka-topics.sh --list --bootstrap-server localhost:9092
# 如列表为空，手动创建：
kafka-topics.sh --create --topic customer-events \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1
```

### Q5：Matplotlib 图表中文显示为方框

```bash
# 安装中文字体
sudo apt-get install fonts-wqy-microhei

# 清除 matplotlib 缓存
rm -rf ~/.cache/matplotlib
```

### Q6：Spark 内存不足

在 `spark-submit` 中增大内存参数：

```bash
--executor-memory 4g \
--driver-memory 4g
```
