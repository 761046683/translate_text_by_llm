# AI Database Translation Tool (AI 数据库翻译工具)

这是一个基于 Python 的高并发、智能数据库翻译工具。它能够从 MySQL 或 PostgreSQL 数据库中读取数据，通过 LLM (如 OpenAI GPT) 进行翻译，并将结果回写至数据库。

该工具具有**相似度去重**、**智能筛选**、**异步并发**和**安全停止**等高级特性，旨在在节省 Token 成本的同时，高效完成大规模文本翻译任务。

## 🚀 功能特性

* **多数据库支持**：支持 `MySQL` 和 `PostgreSQL`。
* **智能清洗**：自动过滤纯数字、纯符号、Emoji 表情等无需翻译的内容，直接标记处理。
* **相似度去重聚合**：
    * 自动提取完全重复的内容。
    * 使用算法计算文本相似度，将相似度 >90% 的文本归为一组。
    * 每组仅翻译一条代表性内容，并将结果应用到组内所有数据，大幅节省 API 费用。
* **高并发异步处理**：使用 Python `asyncio` 和 `aiohttp` 进行高并发请求，支持自定义并发数 (`workers`)。
* **结果校验**：自动检查翻译结果是否丢失了原文中的关键数字信息。
* **优雅退出**：支持通过输入特定指令安全停止程序，确保当前进度被保存。
* **断点续传**：程序会自动跳过已翻译（`aftertrans` 不为空）的数据。

## 🛠️ 安装与环境

1.  **克隆或下载代码**
2.  **安装依赖**
    建议使用 Python 3.8+ 环境。
    ```bash
    pip install -r requirements.txt
    ```

## ⚙️ 配置说明

在使用前，请确保目录下存在 `.env` 和 `config.json` 文件。

### 1. 环境变量配置 (`.env`)

新建 `.env` 文件，配置全局运行参数：

```ini
# 请求限制（预留字段，视API策略调整）
REQUEST_LIMIT=60
# 程序版本号
APP_VERSION=1.0.0
# 翻译队列最大长度，防止内存溢出
QUEUE_LIMIT=5000
# API 请求超时时间（秒）
TIMEOUT=30
```

### 2. 数据源配置 (config.json)

新建 `config.json` 文件，该文件是一个列表，支持配置多个数据源任务。

```json
[
  {
    "tname": "your_table_name",           // 数据库表名
    "connect": {
      "host": "localhost",
      "port": 3306,
      "user": "root",
      "password": "your_password",
      "db": "your_database_name"
    },
    "nname": "任务名称（如：商品描述翻译）",
    "sqltype": "mysql",                   // 数据库类型：'mysql' 或 'pgsql'
    "key": "id",                          // 主键字段名
    "beforetrans": "source_text_column",  // 待翻译字段名
    "aftertrans": "target_text_column",   // 翻译结果保存字段名
    "limit": 1000,                        // 每次运行获取的数据限制 (可选)
    "usemodel": {
      "url": "https://api.openai.com/v1", // LLM API 地址
      "model": "gpt-3.5-turbo",           // 模型名称
      "api_key": "sk-xxxxxxxx",           // API Key
      "prompt": "你是一个专业的翻译助手。"  // 自定义 System Prompt (可选)
    },
    "timename": "created_at",             // 时间筛选字段 (可选)
    "timelimit": ["2023-01-01 00:00:00", "2024-01-01 00:00:00"], // 时间范围 (可选)
    "otherrule": "AND status = 1",        // 额外的 SQL 筛选条件 (可选)
    "pinum": 5,                           // 单次 API 请求打包的条数 (Batch Size)
    "workers": 10                         // 最大异步并发线程数
  }
]
```

## 🖥️ 使用指南

### 启动程序

在终端中运行：

```bash
python main.py
```

### 运行流程

1. **获取数据**：根据配置读取数据库。
2. **本地筛选**：剔除无效内容（纯数字/符号）。
3. **相似度计算**：对剩余数据进行去重和相似度分组。
4. **翻译执行**：启动异步线程请求大模型 API。
5. **结果保存**：翻译结果写入数据库，错误信息写入 `error.log`。

### 停止程序

程序运行过程中，在控制台输入以下数字并回车，即可触发安全停止：

```
123456
```

> **注意**：程序不会立即强行关闭，而是会等待当前正在进行的保存队列写入数据库完毕后安全退出，防止数据丢失。

## 📁 文件结构

- **main.py**：主程序逻辑。
- **config.json**：数据源配置文件。
- **.env**：环境配置文件。
- **requirements.txt**：项目依赖。
- **error.log**：运行过程中产生的错误日志（自动生成）。

## ⚠️ 注意事项

- **数据库备份**：在生产环境运行前，建议备份相关数据表。
- **Prompt 优化**：针对不同的翻译内容，可以在 `config.json` 中调整 `prompt` 字段以获得更好的翻译效果。
- **相似度阈值**：代码中默认相似度合并阈值为 90%，如需调整请修改代码中的 `difflib.SequenceMatcher` 部分。