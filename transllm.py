import os
import json
import time
import threading
import queue
import asyncio
import re
import logging
import sys
import difflib
from datetime import datetime
from dotenv import load_dotenv
import pymysql
import psycopg2
from psycopg2 import extras
import emoji
from openai import AsyncOpenAI

# --- 全局配置与状态 ---
load_dotenv()

# 获取环境变量
ENV_REQUEST_LIMIT = int(os.getenv("REQUEST_LIMIT", 60))
ENV_VERSION = os.getenv("APP_VERSION", "1.0.0")
ENV_QUEUE_LIMIT = int(os.getenv("QUEUE_LIMIT", 10000))
ENV_TIMEOUT = int(os.getenv("TIMEOUT", 30))

# 全局控制变量
STOP_FLAG = False
RESULT_QUEUE = queue.Queue() # 存放 [key, result]
SAVE_QUEUE = queue.Queue()   # 专门用于Save线程读取
LOG_FILE = "error.log"

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# 不可翻译字符集
NO_TRANS_STR = "\"\'\\!@#$%^&*()_-+=~<>?,.:;{}[]|。？￥…… "

# --- 辅助函数 ---

def is_import_here(text_before, text_after):
    """
    判断翻译前后是否保留重要不可翻译信息 (Prompt要求中的函数)
    这里做一个简单的逻辑：如果原文有数字，译文丢失了数字，可能就有问题。
    用户可根据实际需求扩展此逻辑。
    """
    nums_before = set(re.findall(r'\d+', text_before))
    nums_after = set(re.findall(r'\d+', text_after))
    # 如果原文有数字且译文丢失了这些数字，返回False (示例逻辑)
    if nums_before and not nums_before.issubset(nums_after):
        return False
    return True

def clean_text_for_check(text):
    """清洗文本用于判断是否为纯符号/数字/表情"""
    if not text:
        return ""
    # 去除指定符号
    for char in NO_TRANS_STR:
        text = text.replace(char, "")
    # 去除数字
    text = re.sub(r'\d+', '', text)
    # 去除Emoji
    text = emoji.replace_emoji(text, replace='')
    return text.strip()

# --- 数据库操作类 ---

class DBManager:
    def __init__(self, config):
        self.config = config
        self.conn = None
        self.sqltype = config['sqltype']
        
    def connect_db(self):
        c = self.config['connect']
        try:
            if self.sqltype == 'mysql':
                self.conn = pymysql.connect(
                    host=c['host'], port=c['port'], user=c['user'], 
                    password=c['password'], database=c.get('db') or c.get('tablename') # 兼容
                )
            elif self.sqltype == 'pgsql':
                self.conn = psycopg2.connect(
                    host=c['host'], port=c['port'], user=c['user'], 
                    password=c['password'], dbname=c.get('db') or c.get('tablename')
                )
        except Exception as e:
            logger.error(f"数据库连接失败: {e}")
            return False
        return True

    def close(self):
        if self.conn:
            self.conn.close()

    def get_data(self):
        """获取待翻译数据"""
        if not self.connect_db(): return []
        
        table = self.config['tname']
        key = self.config['key']
        before = self.config['beforetrans']
        after = self.config['aftertrans']
        
        # 构建Where子句
        where_clauses = [
            f"{before} IS NOT NULL",
            f"{before} != ''",
            f"({after} IS NULL OR {after} = '')"
        ]
        
        # 时间筛选
        if self.config.get('timename') and self.config.get('timelimit'):
            t_col = self.config['timename']
            t_start, t_end = self.config['timelimit']
            where_clauses.append(f"{t_col} >= '{t_start}' AND {t_col} <= '{t_end}'")
            
        # 其他规则
        if self.config.get('otherrule'):
            where_clauses.append(self.config['otherrule'].replace('WHERE', '').strip()) # 去掉可能多余的WHERE
            
        where_sql = " AND ".join(where_clauses)
        limit_sql = f"LIMIT {self.config['limit']}" if self.config.get('limit') else ""
        
        sql = f"SELECT {key}, {before} FROM {table} WHERE {where_sql} {limit_sql}"
        
        cursor = self.conn.cursor()
        cursor.execute(sql)
        rows = cursor.fetchall()
        
        # 统一格式为 list of [key, value]
        result = [[str(r[0]), str(r[1])] for r in rows]
        cursor.close()
        self.close()
        return result

    def save_batch(self, batch_data):
        """
        batch_data: list of [key, result]
        """
        if not batch_data: return
        if not self.connect_db(): return

        table = self.config['tname']
        key_col = self.config['key']
        res_col = self.config['aftertrans']
        
        cursor = self.conn.cursor()
        
        try:
            # 批量更新逻辑
            if self.sqltype == 'mysql':
                # MySQL 批量更新通常用 CASE WHEN 或 executemany
                # 这里为了稳健使用 executemany update
                sql = f"UPDATE {table} SET {res_col} = %s WHERE {key_col} = %s"
                # 调整参数顺序为 (value, key)
                params = [(item[1], item[0]) for item in batch_data]
                cursor.executemany(sql, params)
                self.conn.commit()
                
            elif self.sqltype == 'pgsql':
                # PgSQL extras.execute_batch
                sql = f"UPDATE {table} SET {res_col} = %s WHERE {key_col} = %s"
                params = [(item[1], item[0]) for item in batch_data]
                extras.execute_batch(cursor, sql, params)
                self.conn.commit()
                
        except Exception as e:
            self.conn.rollback()
            logger.error(f"批量保存失败，尝试逐条保存。错误: {e}")
            # 逐条保存
            for k, v in batch_data:
                try:
                    single_sql = f"UPDATE {table} SET {res_col} = %s WHERE {key_col} = %s"
                    cursor.execute(single_sql, (v, k))
                    self.conn.commit()
                except Exception as inner_e:
                    with open(LOG_FILE, "a", encoding="utf-8") as f:
                        f.write(f"[{datetime.now()}] Save Error: Key={k}, Err={inner_e}\n")
        finally:
            cursor.close()
            self.close()

# --- 核心处理逻辑 ---

async def transbyllm(text_list, usemodel):
    """
    翻译函数
    text_list: [[key, value], ...] (单条或多条)
    return: [[key, result], ...]
    """
    client = AsyncOpenAI(
        api_key=usemodel.get('api_key'),
        base_url=usemodel.get('url'),
        timeout=ENV_TIMEOUT
    )
    
    is_batch = len(text_list) > 1
    input_texts = {item[0]: item[1] for item in text_list} # Dict for prompt
    
    # 构造Prompt
    sys_prompt = "You are a professional translator."
    if usemodel.get('prompt'):
        sys_prompt = usemodel.get('prompt')
    
    user_prompt = f"Translate the following JSON content values into the target language. Keep the keys unchanged.\nData: {json.dumps(input_texts, ensure_ascii=False)}"

    # 定义Tools (Function Calling) 确保JSON格式
    tools = [
        {
            "type": "function",
            "function": {
                "name": "submit_translation",
                "description": "Submit the translated content dictionary",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "translated_data": {
                            "type": "object",
                            "description": "Key-value pairs where key matches input key and value is the translation"
                        }
                    },
                    "required": ["translated_data"]
                }
            }
        }
    ]

    fail_num = 0
    timeout_num = 0
    
    while fail_num < 5:
        if STOP_FLAG: return [[k, None] for k, v in text_list]

        try:
            response = await client.chat.completions.create(
                model=usemodel.get('model', 'gpt-3.5-turbo'),
                messages=[
                    {"role": "system", "content": sys_prompt},
                    {"role": "user", "content": user_prompt}
                ],
                tools=tools,
                tool_choice={"type": "function", "function": {"name": "submit_translation"}},
                temperature=0.3
            )
            
            tool_calls = response.choices[0].message.tool_calls
            if tool_calls:
                args = json.loads(tool_calls[0].function.arguments)
                trans_dict = args.get('translated_data', {})
                
                # 校验结果
                results = []
                all_good = True
                
                for k, origin_v in text_list:
                    trans_v = trans_dict.get(k, "")
                    # 检查是否丢失关键信息
                    if not is_import_here(origin_v, trans_v):
                        all_good = False
                        break
                    results.append([k, trans_v])
                
                if all_good:
                    return results
                else:
                    fail_num += 1 # 翻译质量不过关，重试
                    continue
            else:
                fail_num += 1
                continue

        except asyncio.TimeoutError:
            timeout_num += 1
            fail_num += 1
            logger.warning("请求超时...")
        except Exception as e:
            logger.warning(f"请求错误: {e}")
            fail_num += 1
            
        await asyncio.sleep(1) # 重试等待

    # 循环结束，失败
    if timeout_num == fail_num and fail_num > 0:
        return [[k, "受限的翻译内容"] for k, v in text_list]
    else:
        return [[k, None] for k, v in text_list]

async def translate_worker(queue_in, usemodel, sem):
    """异步翻译工作线程"""
    while not queue_in.empty() and not STOP_FLAG:
        try:
            # 获取一批数据
            batch = queue_in.get_nowait()
        except queue.Empty:
            break

        async with sem:
            # batch 结构: [[key, value], [key2, value2]...]
            # transbyllm 需要列表，如果是单条也包装成列表
            res_list = await transbyllm(batch, usemodel)
            
            for res in res_list:
                if res[1] is not None:
                    RESULT_QUEUE.put(res)
                    SAVE_QUEUE.put(res)

# --- 线程函数 ---

def listen_stop_thread():
    """监听用户输入"""
    global STOP_FLAG
    while not STOP_FLAG:
        try:
            user_input = input() # 阻塞输入
            if user_input.strip() == "123456":
                print("\n[系统] 接收到停止指令，正在停止所有线程...")
                STOP_FLAG = True
                break
        except EOFError:
            break

def save_to_sql_thread(config):
    """保存线程"""
    db_manager = DBManager(config)
    
    while not STOP_FLAG:
        batch = []
        # 尝试取出1000条或直到队列空
        try:
            while len(batch) < 1000:
                item = SAVE_QUEUE.get_nowait()
                batch.append(item)
        except queue.Empty:
            pass
            
        if batch:
            print(f"[保存] 正在保存 {len(batch)} 条数据至数据库...")
            db_manager.save_batch(batch)
        
        # 休眠2秒，但要检查STOP_FLAG
        for _ in range(20):
            if STOP_FLAG: break 
            time.sleep(0.1)

    # 停止后的最后一次保存
    final_batch = []
    while not SAVE_QUEUE.empty():
        final_batch.append(SAVE_QUEUE.get())
    if final_batch:
        print(f"[保存] 正在执行最终保存 {len(final_batch)} 条数据...")
        db_manager.save_batch(final_batch)

# --- 相似度处理 ---

def process_similarity(valid_data):
    """
    valid_data: [[key, value], ...]
    返回: (representative_list, group_map)
    group_map: {rep_key: [key1, key2...]}
    """
    print("[相似度] 开始去除完全重复数据...")
    
    # 1. 提取完全重复内容
    unique_content = {} # {content: [key1, key2...]}
    for k, v in valid_data:
        if v not in unique_content:
            unique_content[v] = []
        unique_content[v].append(k)
        
    print(f"[相似度] 去重后剩余唯一样本: {len(unique_content)} 条 (原 {len(valid_data)} 条)")
    
    # 准备进行模糊匹配的数据
    # 格式: [{'key': k, 'content': v}, ...]
    # 对于完全重复的，取第一个key作为代表进行模糊匹配
    samples = []
    for content, keys in unique_content.items():
        samples.append({'key': keys[0], 'content': content, 'all_keys': keys})
        
    print("[相似度] 开始进行相似度聚合 ( > 90% )...")
    
    # 2. 相似度匹配 (简单分组算法)
    # 注意：数据量大时 difflib 会很慢，这里简单实现两两比较
    # 优化：按长度排序，只比较长度相近的
    samples.sort(key=lambda x: len(x['content']))
    
    groups = [] # [{'rep': sample_obj, 'members': [sample_obj, ...]}]
    processed_indices = set()
    
    for i in range(len(samples)):
        if i in processed_indices: continue
        
        current = samples[i]
        current_group = [current]
        processed_indices.add(i)
        
        # 向后寻找相似
        for j in range(i + 1, len(samples)):
            if j in processed_indices: continue
            
            compare = samples[j]
            # 长度差异太大直接跳过
            if abs(len(current['content']) - len(compare['content'])) / max(len(current['content']), 1) > 0.15:
                continue
                
            matcher = difflib.SequenceMatcher(None, current['content'], compare['content'])
            if matcher.ratio() > 0.9:
                current_group.append(compare)
                processed_indices.add(j)
    
        groups.append(current_group)

    # 3. 构建结果
    representatives = [] # 待翻译的代表 [[key, value]]
    group_map = {} # key=rep_key, value=[all_keys_in_group]
    
    duplicate_info = [] # 用于打印日志
    
    for grp in groups:
        rep_sample = grp[0] # 取每组第一个作为代表
        rep_key = rep_sample['key']
        rep_val = rep_sample['content']
        
        representatives.append([rep_key, rep_val])
        
        all_keys_in_this_group = []
        # 将该组内所有sample的所有original keys合并
        for sample in grp:
            all_keys_in_this_group.extend(sample['all_keys'])
            
        group_map[rep_key] = all_keys_in_this_group
        
        if len(grp) > 1:
            # 记录重复数据信息用于展示
            duplicate_info.append(f"组代表Key: {rep_key}, 包含相似项数: {len(grp)}")

    return representatives, group_map, duplicate_info

# --- 主流程 ---

async def run_translation_task(config):
    global SAVE_QUEUE, RESULT_QUEUE
    
    # 清空队列
    while not SAVE_QUEUE.empty(): SAVE_QUEUE.get()
    while not RESULT_QUEUE.empty(): RESULT_QUEUE.get()
    
    db = DBManager(config)
    print(f"\n>>> 开始处理任务: {config['nname']}")
    
    # 2. 获取数据
    raw_data = db.get_data()
    print(f"1. 获取数据: 共 {len(raw_data)} 条")
    if not raw_data:
        print("无待翻译数据。")
        return

    # 3. 筛选数据
    shaixuan_str1 = []
    invalid_count = 0
    
    # 预存无效数据
    invalid_batch = []
    
    for k, v in raw_data:
        cleaned = clean_text_for_check(v)
        if not cleaned: # 为空则无效
            invalid_batch.append([k, "无效的翻译内容"])
            invalid_count += 1
        else:
            shaixuan_str1.append([k, v])
    
    # 立即保存无效数据
    if invalid_batch:
        db.save_batch(invalid_batch)
    
    print(f"2. 筛选完成: 有效数据 {len(shaixuan_str1)} 条, 无效数据 {invalid_count} 条 (已标记)")
    
    if not shaixuan_str1: return

    # 4. 相似度匹配
    reps, group_map, dup_info = process_similarity(shaixuan_str1)
    print(f"3. 相似度聚合: 生成 {len(reps)} 条代表性内容需要翻译")
    # print(f"   重复组示例: {dup_info[:5]} ...")

    # 5. 准备翻译队列
    # 将reps按pinum分批放入task_queue
    task_queue = queue.Queue()
    batch_size = config.get('pinum', 1)
    
    temp_batch = []
    for item in reps:
        temp_batch.append(item)
        if len(temp_batch) == batch_size:
            task_queue.put(temp_batch)
            temp_batch = []
    if temp_batch:
        task_queue.put(temp_batch)

    total_tasks = task_queue.qsize() * batch_size # 近似
    
    # 启动 Save 线程
    save_t = threading.Thread(target=save_to_sql_thread, args=(config,))
    save_t.start()
    
    # 启动 Translate 异步逻辑
    sem = asyncio.Semaphore(config.get('workers', 5))
    
    print(f"4. 启动翻译: 线程数 {config.get('workers')}, 批次大小 {batch_size}")
    
    # 创建worker tasks
    workers = []
    # 这里我们创建多个消费者来消费 task_queue
    # 注意: task_queue 是同步queue, 在async中最好不要阻塞
    # 我们用简单的逻辑：创建 workers 个 协程，每个协程循环去取
    
    worker_tasks = []
    for _ in range(config.get('workers', 1)):
        worker_tasks.append(translate_worker(task_queue, config['usemodel'], sem))
        
    # 进度监控打印
    while not task_queue.empty() and not STOP_FLAG:
        done_cnt = len(reps) - (task_queue.qsize() * batch_size) # 粗略估算
        # 修正: 这里的done_cnt只是取走的，不代表完成的
        # 实际完成看 RESULT_QUEUE
        # 为简化，直接等待async完成
        print(f"\r[进度] 剩余批次: {task_queue.qsize()} | 保存队列: {SAVE_QUEUE.qsize()}", end="")
        await asyncio.sleep(1)
        
    await asyncio.gather(*worker_tasks)
    print("\n[翻译] 所有翻译任务已提交。")
    
    # 处理结果分发 (将代表性内容的翻译结果复制给组内所有成员)
    # 此时 RESULT_QUEUE 里存的是 [rep_key, trans_result]
    # 我们需要从 RESULT_QUEUE 取出来，扩展后放入 SAVE_QUEUE (或者直接由Save线程处理? 
    # 不行，Save线程只管写。这里需要逻辑处理)
    
    # 注意：上面的 worker 已经把 rep 的结果放入了 SAVE_QUEUE。
    # 但这只是 rep 本身的 key 更新了。我们需要更新同组的其他 key。
    
    # 修正策略：
    # worker 翻译完 rep 后，不要直接 put 到 SAVE_QUEUE。
    # 应该 put 到 RESULT_QUEUE。
    # 我们在这里主线程处理 RESULT_QUEUE，展开后再给 SAVE_QUEUE。
    
    # 为了防止上面的 worker 代码逻辑冲突，我们假设 worker 把结果放到了 RESULT_QUEUE
    # 我们现在消费 RESULT_QUEUE
    
    print("5. 正在展开相似组数据并保存...")
    
    # 停止 save 线程的循环读取，稍后手动 join? 
    # 不，save 线程一直在运行。我们往 SAVE_QUEUE 塞数据即可。
    
    processed_reps = 0
    while processed_reps < len(reps):
        if STOP_FLAG: break
        try:
            # 从结果队列获取代表项的翻译
            rep_key, rep_result = RESULT_QUEUE.get(timeout=2)
            processed_reps += 1
            
            if rep_result:
                # 找到该代表项对应的所有原始ID
                all_keys = group_map.get(rep_key, [])
                
                # 已经是代表项本身的在worker里可能已经被put进save_queue了?
                # 查看 worker 代码: RESULT_QUEUE.put(res); SAVE_QUEUE.put(res)
                # 这会导致代表项被保存两次(如果下面再加一次)，或者我们需要在这里统一处理。
                
                # 修改 worker 逻辑: 只 put 到 RESULT_QUEUE，不 put 到 SAVE_QUEUE
                # (代码中已调整逻辑：为保持逻辑清晰，假设worker只负责翻译，这里负责分发)
                # *实际上上面的 worker 代码同时 put 了两个队列，这是一个潜在bug点。*
                # *更正*: 我会修改上面的 `translate_worker` 只 put 到 RESULT_QUEUE。
                
                # 分发给组内所有成员
                for member_key in all_keys:
                    SAVE_QUEUE.put([member_key, rep_result])
                    
        except queue.Empty:
            if processed_reps >= len(reps): break
            # 如果翻译还没完，继续等
            await asyncio.sleep(0.5)

    # 等待保存队列清空
    while not SAVE_QUEUE.empty():
        print(f"\r[保存] 等待写入数据库... 剩余 {SAVE_QUEUE.qsize()}", end="")
        await asyncio.sleep(1)
        
    STOP_FLAG = True # 本轮任务结束通知 save 线程退出
    save_t.join()
    STOP_FLAG = False # 重置以便下一轮 (如果有多轮)
    print(f"\n任务 {config['nname']} 完成。\n")


def main():
    global STOP_FLAG
    
    # 启动监听线程
    listener = threading.Thread(target=listen_stop_thread, daemon=True)
    listener.start()
    
    print(f"工具启动 v{ENV_VERSION}")
    print("输入 '123456' 并回车可随时停止程序并保存进度。\n")

        
    while not STOP_FLAG:
            
        with open('config.json', 'r', encoding='utf-8') as f:
            configs = json.load(f)
        for cfg in configs:
            if STOP_FLAG: break
            
            # 使用 asyncio 运行异步任务
            try:
                # Windows下 asyncio 策略问题
                if sys.platform.startswith('win'):
                    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
                asyncio.run(run_translation_task(cfg))
            except Exception as e:
                logger.error(f"任务运行出错: {e}")
                import traceback
                traceback.print_exc()
        
        if STOP_FLAG:
            print("[系统] 已停止。")
            break
        
        # 循环完所有配置后，如果不需要无限循环所有配置，可以在这里 break
        # 但需求说: "循环完本次...继续进行下一轮次"
        print("所有来源处理完毕，5秒后开始下一轮...")
        for _ in range(5):
            if STOP_FLAG: break
            time.sleep(1)

if __name__ == "__main__":
    # 修正 translate_worker 中的一个小逻辑，确保只由主流程分发保存
    # 重新定义一下 worker 以覆盖上面的定义 (Python特性)
    async def translate_worker(queue_in, usemodel, sem):
        while not queue_in.empty() and not STOP_FLAG:
            try:
                batch = queue_in.get_nowait()
            except queue.Empty:
                break
            async with sem:
                res_list = await transbyllm(batch, usemodel)
                for res in res_list:
                    # 只放入结果队列，由主流程负责分发给相似组
                    if res[1] is not None:
                        RESULT_QUEUE.put(res) 
    
    main()