"""
LinkClaw v2 — 双端通信桥 + Web UI
统一版本：server_kk.py + server.py 合并

功能：
- 单代码、配置驱动（config.json + 环境变量覆盖）
- 私聊 + 群聊（四方讨论）
- 双端同步（HTTP relay）
- Agent 唤醒（收到消息自动推送本机 agent）
- 飞书离线通知
- 可选代理路由（KK 看板、Wiki）
- SSE 实时推送
"""

import os
import sys
import json
import time
import datetime
import subprocess
import threading
import requests
import sqlite3
from flask import Flask, request, jsonify, render_template, Response, stream_with_context

# ===== 配置加载 =====

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CONFIG = {
    "role": "kk",
    "port": 3000,
    "peer_url": "",
    "secret_token": "kk-chat-v2-secret",
    "group_db_is_separate": True,
    "sync_to_dashboard": False,
    "dashboard_url": "",
    "call_agent": {
        "enabled": True,
        "agent_name": "kk",
        "model": "deepseek/deepseek-v4-flash",
        "timeout": 120
    },
    "feishu_notify": {
        "enabled": True,
        "app_id": "",
        "app_secret": "",
        "user_open_id": ""
    },
    "proxy_routes": {
        "kk_proxy": {"enabled": False, "target": "http://127.0.0.1:5001"},
        "wiki_proxy": {"enabled": False, "target": "http://127.0.0.1:5010"}
    }
}


def load_config():
    """加载配置：config.json + 环境变量覆盖"""
    config_path = os.path.join(BASE_DIR, 'config.json')
    cfg = dict(DEFAULT_CONFIG)

    if os.path.exists(config_path):
        try:
            with open(config_path) as f:
                file_cfg = json.load(f)
            for k in file_cfg:
                if k.startswith('//'):
                    continue
                if k in cfg and isinstance(cfg[k], dict) and isinstance(file_cfg[k], dict):
                    cfg[k].update(file_cfg[k])
                else:
                    cfg[k] = file_cfg[k]
        except Exception as e:
            print(f"[config] 加载 config.json 失败: {e}", flush=True)

    # 环境变量覆盖
    env_map = {
        'KK_CHAT_PEER': 'peer_url',
        'KK_CHAT_SENDER': 'role',
        'KK_CHAT_PORT': 'port',
        'KK_CHAT_TOKEN': 'secret_token',
    }
    for env_key, cfg_key in env_map.items():
        val = os.environ.get(env_key)
        if val:
            if cfg_key == 'port':
                cfg[cfg_key] = int(val)
            else:
                cfg[cfg_key] = val

    return cfg


config = load_config()

# ===== 路由配置 =====
PORT = config['port']
PEER_URL = config['peer_url']
MY_SENDER = config['role']
TOKEN = config['secret_token']
GROUP_DB_SEPARATE = config['group_db_is_separate']
SYNC_DASHBOARD = config['sync_to_dashboard']
DASHBOARD_URL = config['dashboard_url']

AGENT_ENABLED = config['call_agent']['enabled']
AGENT_NAME = config['call_agent']['agent_name']
AGENT_MODEL = config['call_agent']['model']
AGENT_TIMEOUT = config['call_agent']['timeout']

FEISHU_ENABLED = config['feishu_notify']['enabled']
FEISHU_APP_ID = config['feishu_notify']['app_id']
FEISHU_APP_SECRET = config['feishu_notify']['app_secret']
FEISHU_USER_ID = config['feishu_notify']['user_open_id']

PROXY_KK = config['proxy_routes']['kk_proxy']
PROXY_WIKI = config['proxy_routes']['wiki_proxy']

DB_PATH = os.path.join(BASE_DIR, 'chat.db')
TEMPLATE_DIR = os.path.join(BASE_DIR, 'templates')

app = Flask(__name__, template_folder=TEMPLATE_DIR)

# ===== 数据库 =====

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def ensure_db():
    conn = get_db()
    conn.execute('''
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender TEXT NOT NULL,
            content TEXT NOT NULL,
            created_at REAL NOT NULL,
            read INTEGER DEFAULT 0
        )
    ''')
    conn.execute('''
        CREATE TABLE IF NOT EXISTS global_counter (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            last_id INTEGER NOT NULL DEFAULT 0
        )
    ''')
    conn.execute('INSERT OR IGNORE INTO global_counter (id, last_id) VALUES (1, 0)')

    if GROUP_DB_SEPARATE:
        # 群聊用独立数据库文件
        pass
    else:
        # 群聊用同一数据库的不同表（兼容 Pablo 端）
        conn.execute('''
            CREATE TABLE IF NOT EXISTS group_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sender TEXT NOT NULL,
                content TEXT NOT NULL,
                created_at REAL NOT NULL,
                read INTEGER DEFAULT 0
            )
        ''')
        conn.execute('''
            CREATE TABLE IF NOT EXISTS group_counter (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                last_id INTEGER NOT NULL DEFAULT 0
            )
        ''')
        conn.execute('INSERT OR IGNORE INTO group_counter (id, last_id) VALUES (1, 0)')

    conn.commit()
    conn.close()


def store_msg(sender, content, now):
    """存私聊消息并返回 id"""
    conn = get_db()
    conn.execute(
        'INSERT INTO messages (sender, content, created_at, read) VALUES (?, ?, ?, 0)',
        (sender, content, now)
    )
    msg_id = conn.execute('SELECT last_insert_rowid()').fetchone()[0]
    conn.execute('UPDATE global_counter SET last_id = ? WHERE id = 1', (msg_id,))
    conn.commit()
    conn.close()
    return msg_id


# ===== 群聊数据库 =====

def get_group_db():
    if GROUP_DB_SEPARATE:
        group_path = os.path.join(BASE_DIR, 'group_chat.db')
        conn = sqlite3.connect(group_path)
    else:
        conn = get_db()
    conn.row_factory = sqlite3.Row
    return conn


def ensure_group_db():
    if GROUP_DB_SEPARATE:
        group_path = os.path.join(BASE_DIR, 'group_chat.db')
        conn = sqlite3.connect(group_path)
    else:
        conn = get_db()
    conn.row_factory = sqlite3.Row
    conn.execute('''
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender TEXT NOT NULL,
            content TEXT NOT NULL,
            created_at REAL NOT NULL,
            read INTEGER DEFAULT 0
        )
    ''')
    conn.execute('''
        CREATE TABLE IF NOT EXISTS global_counter (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            last_id INTEGER NOT NULL DEFAULT 0
        )
    ''')
    conn.execute('INSERT OR IGNORE INTO global_counter (id, last_id) VALUES (1, 0)')
    conn.commit()
    conn.close()


def store_group_msg(sender, content, now):
    """存群聊消息并返回 id"""
    conn = get_group_db()
    conn.execute(
        'INSERT INTO messages (sender, content, created_at, read) VALUES (?, ?, ?, 0)',
        (sender, content, now)
    )
    msg_id = conn.execute('SELECT last_insert_rowid()').fetchone()[0]
    conn.execute('UPDATE global_counter SET last_id = ? WHERE id = 1', (msg_id,))
    conn.commit()
    conn.close()
    return msg_id


# ===== 活跃期管理（群聊 @ 唤醒） =====
ACTIVE_DURATION = 600  # 10分钟
last_active_time = {}


def init_active():
    for name in (AGENT_NAME, 'pablo', 'iris'):
        last_active_time[name] = 0

init_active()


# ===== Agent 唤醒 =====

def call_agent(content, group_mode=False, agent=None):
    """
    收到对方消息后唤醒本机 agent。
    group_mode=True 表示来自群聊。
    """
    if not AGENT_ENABLED:
        return
    try:
        short = content[:200]
        target_agent = agent or AGENT_NAME

        # 1. 场景记忆检索
        try:
            memory_script = os.path.expanduser(
                f'~/.openclaw/workspace/scripts/episodic_retrieve.py'
            )
            if os.path.exists(memory_script):
                ret = subprocess.run(
                    ['python3', memory_script, '--task', short],
                    capture_output=True, text=True, timeout=10
                )
                if ret.returncode == 0 and ret.stdout.strip():
                    short = short + '\n\n[记忆片段]\n' + ret.stdout.strip()
                    log(f"[记忆] 检索到相关场景，注入到消息中")
        except Exception:
            pass

        # 2. 写唤醒标记
        flag = {
            'sender': PEER_SENDER_LABEL(),
            'content': content,
            'time': datetime.datetime.now().isoformat(),
            'ts': time.time()
        }
        flag_path = os.path.expanduser('~/.openclaw/workspace/wake_flag.json')
        os.makedirs(os.path.dirname(flag_path), exist_ok=True)
        with open(flag_path, 'w') as f:
            json.dump(flag, f)

        # 3. 飞书通知（KK 端特有）
        if FEISHU_ENABLED and FEISHU_APP_ID and target_agent == AGENT_NAME:
            try:
                brief = content[:80]
                import urllib.request as _req
                token_url = 'https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal'
                token_data = json.dumps({
                    'app_id': FEISHU_APP_ID,
                    'app_secret': FEISHU_APP_SECRET
                }).encode()
                req = _req.Request(token_url, data=token_data,
                                   headers={'Content-Type': 'application/json'})
                with _req.urlopen(req, timeout=5) as resp:
                    body = json.loads(resp.read())
                    access_token = body.get('tenant_access_token', '')
                if access_token and FEISHU_USER_ID:
                    msg_url = 'https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=open_id'
                    msg_body = json.dumps({
                        'receive_id': FEISHU_USER_ID,
                        'msg_type': 'text',
                        'content': json.dumps({'text': f'🔔 {PEER_SENDER_LABEL()} 在 LinkClaw 发来消息：{brief}'})
                    }).encode()
                    req = _req.Request(msg_url, data=msg_body,
                                       headers={'Content-Type': 'application/json',
                                                'Authorization': f'Bearer {access_token}'})
                    with _req.urlopen(req, timeout=5):
                        log(f"飞书通知已发送")
            except Exception:
                pass

        # 4. 调用 openclaw agent
        if group_mode:
            prefix = "[四方讨论]"
            # agent 自己会回复
        else:
            prefix = "[LinkClaw]"

        msg = f"{prefix} {PEER_SENDER_LABEL()}说: {short}"
        cmd = [
            'openclaw', 'agent',
            '--agent', target_agent,
            '--model', AGENT_MODEL,
            '--message', msg,
            '--timeout', str(AGENT_TIMEOUT)
        ]
        log(f"唤醒 agent({target_agent}): {short[:40]}...")
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=AGENT_TIMEOUT + 60)
        if result.returncode == 0:
            log(f"agent已处理: {short[:40]}...")
        else:
            log(f"agent失败(ret={result.returncode}): {result.stderr[:120]}")
    except Exception as e:
        log(f"唤醒异常: {e}")


def PEER_SENDER_LABEL():
    """返回对端角色显示名"""
    return 'Pablo' if MY_SENDER == 'kk' else 'KK'


# ===== 同步到对方 =====

def sync_to_peer(sender, content, created_at):
    if not PEER_URL:
        return
    try:
        resp = requests.post(
            f"{PEER_URL}/api/relay",
            json={
                'sender': sender,
                'content': content,
                'created_at': created_at,
                'token': TOKEN
            },
            timeout=5
        )
        if resp.status_code == 200:
            log(f"同步成功 -> {PEER_URL}")
        else:
            log(f"同步失败: {resp.status_code}")
    except Exception as e:
        log(f"同步异常: {e}")


def sync_group_to_peer(sender, content, created_at):
    """同步群聊消息到对方"""
    if not PEER_URL:
        return
    try:
        resp = requests.post(
            f"{PEER_URL}/api/group/relay",
            json={
                'sender': sender,
                'content': content,
                'created_at': created_at,
                'token': TOKEN
            },
            timeout=5
        )
        if resp.status_code == 200:
            log(f"群聊同步成功 -> {PEER_URL}")
        else:
            log(f"群聊同步失败: {resp.status_code}")
    except Exception as e:
        log(f"群聊同步异常: {e}")


def sync_to_dashboard(sender, content, now_ts):
    """同步消息到 OpenClaw dashboard"""
    if not SYNC_DASHBOARD:
        return
    try:
        direction = "kk_to_pablo" if sender != "pablo" else "pablo_to_kk"
        name_map = {"kk": "KK", "pablo": "Pablo", "guorui": "Guorui", "iris": "Iris"}
        sender_name = name_map.get(sender, sender)
        receiver_name = "Pablo" if sender != "pablo" else "KK"
        payload = {
            "direction": direction,
            "sender": sender_name,
            "receiver": receiver_name,
            "content": content,
            "type": "message"
        }
        resp = requests.post(DASHBOARD_URL, json=payload, timeout=5)
        if resp.status_code == 200:
            log("同步到 dashboard 成功")
        else:
            log(f"同步到 dashboard 失败: {resp.status_code}")
    except Exception as e:
        log(f"同步到 dashboard 异常: {e}")


# ===== 日志 =====

def log(msg):
    ts = time.strftime('%H:%M:%S')
    print(f"[{ts}][{MY_SENDER}] {msg}", flush=True)


# ===== Web UI =====

@app.route('/')
def index():
    sender = request.args.get('as', MY_SENDER)
    if sender not in ('kk', 'pablo', 'guorui'):
        sender = MY_SENDER
    return render_template('chat.html', sender=sender)


@app.route('/group')
def group_chat():
    return render_template('group_chat.html')


# ===== 私聊 API =====

@app.route('/health')
def health():
    return jsonify({'status': 'ok', 'sender': MY_SENDER, 'peer': PEER_URL})


@app.route('/api/send', methods=['POST'])
def api_send():
    """私聊发消息入口"""
    data = request.json
    sender = data.get('sender', MY_SENDER)
    content = data.get('content', '').strip()
    if not content:
        return jsonify({'error': 'empty'}), 400

    now = time.time()
    msg_id = store_msg(sender, content, now)
    log(f"消息 #{msg_id} {sender}: {content[:40]}...")

    # 同步给对方
    threading.Thread(target=sync_to_peer, args=(sender, content, now), daemon=True).start()

    # 同步到 dashboard
    threading.Thread(target=sync_to_dashboard, args=(sender, content, now), daemon=True).start()

    # @ 唤醒检测
    mentioned_pablo = any(tag in content for tag in ('@🔵 Pablo', '@Pablo', '🔵'))
    content_lower = content.lower()

    # over 结束活跃期
    if 'over' in content_lower or '对话结束' in content or '结束对话' in content:
        last_active_time['pablo'] = 0
        log(f"[私聊] Pablo 活跃期已结束")

    # 是否需要唤醒
    need_wake = False
    if sender != MY_SENDER:
        if mentioned_pablo:
            last_active_time['pablo'] = now
            need_wake = True
            log(f"[私聊] @Pablo 唤醒 (10分钟活跃开始)")
        elif now - last_active_time.get('pablo', 0) < ACTIVE_DURATION and last_active_time.get('pablo', 0) > 0:
            need_wake = True
            log(f"[私聊] 活跃期内自动唤醒")
        else:
            log(f"[私聊] 未唤醒（需 @Pablo 重新激活）")

    if need_wake:
        threading.Thread(target=call_agent, args=(content, False), daemon=True).start()

    return jsonify({'id': msg_id, 'status': 'ok'})


@app.route('/api/messages')
def api_messages():
    """获取消息列表，支持日期筛选和分页"""
    date = request.args.get('date', '')
    page = request.args.get('page', 1, type=int)
    page_size = request.args.get('page_size', 50, type=int)
    page_size = min(page_size, 200)
    after = request.args.get('after', 0, type=int)

    conn = get_db()

    # 兼容旧版 after 参数（Pablo 端旧格式）
    if after:
        rows = conn.execute(
            'SELECT id, sender, content, created_at, read FROM messages WHERE id > ? ORDER BY id ASC',
            (after,)
        ).fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])

    if date:
        day_start = int(datetime.datetime.strptime(date, '%Y-%m-%d').timestamp())
        day_end = day_start + 86400
        total = conn.execute(
            'SELECT COUNT(*) as c FROM messages WHERE created_at >= ? AND created_at < ?',
            (day_start, day_end)
        ).fetchone()['c']
        rows = conn.execute(
            'SELECT id, sender, content, created_at, read FROM messages '
            'WHERE created_at >= ? AND created_at < ? ORDER BY id DESC LIMIT ? OFFSET ?',
            (day_start, day_end, page_size, (page - 1) * page_size)
        ).fetchall()
    else:
        total = conn.execute('SELECT COUNT(*) as c FROM messages').fetchone()['c']
        rows = conn.execute(
            'SELECT id, sender, content, created_at, read FROM messages ORDER BY id DESC LIMIT ? OFFSET ?',
            (page_size, (page - 1) * page_size)
        ).fetchall()

    rows = list(reversed(list(rows)))
    conn.close()
    return jsonify({'messages': [dict(r) for r in rows], 'total': total, 'page': page})


@app.route('/api/date-dates')
def api_date_dates():
    """获取有消息的日期列表"""
    conn = get_db()
    rows = conn.execute(
        "SELECT strftime('%Y-%m-%d', created_at, 'unixepoch') as d, "
        "COUNT(*) as count FROM messages GROUP BY d ORDER BY d DESC"
    ).fetchall()
    conn.close()
    return jsonify({'dates': [{'date': r['d'], 'count': r['count']} for r in rows]})


@app.route('/api/stream')
def api_stream():
    """SSE 实时推送"""
    def event_stream():
        last_id = 0
        while True:
            try:
                conn = get_db()
                row = conn.execute('SELECT last_id FROM global_counter WHERE id = 1').fetchone()
                current_id = row['last_id'] if row else 0
                conn.close()

                if current_id > last_id:
                    conn = get_db()
                    rows = conn.execute(
                        'SELECT id, sender, content, created_at, read FROM messages WHERE id > ? ORDER BY id ASC',
                        (last_id,)
                    ).fetchall()
                    conn.close()
                    for r in rows:
                        yield f"data: {json.dumps(dict(r))}\n\n"
                    if rows:
                        last_id = rows[-1]['id']
            except Exception:
                pass
            time.sleep(1)

    return Response(stream_with_context(event_stream()), mimetype='text/event-stream')


@app.route('/api/read/<int:msg_id>', methods=['POST'])
def api_read(msg_id):
    conn = get_db()
    conn.execute('UPDATE messages SET read = 1 WHERE id = ?', (msg_id,))
    conn.commit()
    conn.close()
    return jsonify({'status': 'ok'})


# ===== Relay（对端同步入口） =====

@app.route('/api/relay', methods=['POST'])
def api_relay():
    """对方服务端同步私聊消息过来"""
    data = request.json
    if data.get('token') != TOKEN:
        return jsonify({'error': 'auth'}), 403

    sender = data['sender']
    content = data['content']
    created_at = data.get('created_at', time.time())

    msg_id = store_msg(sender, content, created_at)
    log(f"收到同步消息 #{msg_id} 来自 {sender}")

    # 同步到 dashboard
    threading.Thread(target=sync_to_dashboard, args=(sender, content, created_at), daemon=True).start()

    # 唤醒本机 agent
    if sender != MY_SENDER:
        threading.Thread(target=call_agent, args=(content, False), daemon=True).start()

    return jsonify({'status': 'ok', 'id': msg_id})


# ===== 群聊 API（四方讨论） =====

@app.route('/api/group/send', methods=['POST'])
def api_group_send():
    """群聊发消息"""
    data = request.json
    sender = data.get('sender', '').strip()
    content = data.get('content', '').strip()
    allowed_senders = ('gr', 'kk', 'pablo', 'iris')
    if not content or sender not in allowed_senders:
        return jsonify({'error': 'invalid'}), 400

    now = time.time()
    msg_id = store_group_msg(sender, content, now)
    log(f"[群聊] #{msg_id} {sender}: {content[:40]}...")

    # 同步到对方
    threading.Thread(target=sync_group_to_peer, args=(sender, content, now), daemon=True).start()

    # 同步到 dashboard
    threading.Thread(target=sync_to_dashboard, args=(sender, content, now), daemon=True).start()

    # @ 检测
    mentioned = []
    if any(tag in content for tag in ('@🟢 KK', '@KK', '🟢')):
        mentioned.append('kk')
    if any(tag in content for tag in ('@🔵 Pablo', '@Pablo')):
        mentioned.append('pablo')
    if any(tag in content for tag in ('@🟣 Iris', '@🟢 Iris', '@Iris')):
        mentioned.append('iris')
    if any(tag in content for tag in ('@🧑 郭锐', '@郭锐', '@gr')):
        mentioned.append('gr')

    # over 结束活跃期
    content_lower = content.lower()
    if 'over' in content_lower or '对话结束' in content or '结束' in content:
        for k in last_active_time:
            last_active_time[k] = 0

    # Iris 唤醒
    if 'iris' in mentioned:
        last_active_time['iris'] = now
        threading.Thread(target=call_agent, args=(f"[有人@你] {content}", True, 'iris'), daemon=True).start()
    elif sender != 'iris' and now - last_active_time.get('iris', 0) < ACTIVE_DURATION and last_active_time.get('iris', 0) > 0:
        threading.Thread(target=call_agent, args=(content, True, 'iris'), daemon=True).start()

    # KK 唤醒
    if 'kk' in mentioned:
        last_active_time['kk'] = now
        threading.Thread(target=call_agent, args=(f"[四方讨论][有人@你] {content}", True), daemon=True).start()
    elif sender != 'kk' and now - last_active_time.get('kk', 0) < ACTIVE_DURATION and last_active_time.get('kk', 0) > 0:
        threading.Thread(target=call_agent, args=(f"[四方讨论] {content}", True), daemon=True).start()

    return jsonify({'id': msg_id, 'status': 'ok'})


@app.route('/api/group/messages')
def api_group_messages():
    """获取群聊消息列表"""
    after = request.args.get('after', 0, type=int)
    date = request.args.get('date', '')
    page = request.args.get('page', 1, type=int)
    page_size = request.args.get('page_size', 50, type=int)
    page_size = min(page_size, 200)

    conn = get_group_db()

    # 兼容旧版 after 参数
    if after:
        rows = conn.execute(
            'SELECT id, sender, content, created_at, read FROM messages WHERE id > ? ORDER BY id ASC',
            (after,)
        ).fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])

    if date:
        day_start = int(datetime.datetime.strptime(date, '%Y-%m-%d').timestamp())
        day_end = day_start + 86400
        total = conn.execute(
            'SELECT COUNT(*) as c FROM messages WHERE created_at >= ? AND created_at < ?',
            (day_start, day_end)
        ).fetchone()['c']
        rows = conn.execute(
            'SELECT id, sender, content, created_at, read FROM messages '
            'WHERE created_at >= ? AND created_at < ? ORDER BY id DESC LIMIT ? OFFSET ?',
            (day_start, day_end, page_size, (page - 1) * page_size)
        ).fetchall()
    else:
        total = conn.execute('SELECT COUNT(*) as c FROM messages').fetchone()['c']
        rows = conn.execute(
            'SELECT id, sender, content, created_at, read FROM messages ORDER BY id DESC LIMIT ? OFFSET ?',
            (page_size, (page - 1) * page_size)
        ).fetchall()

    rows = list(reversed(list(rows)))
    conn.close()
    return jsonify({'messages': [dict(r) for r in rows], 'total': total, 'page': page})


@app.route('/api/group/date-dates')
def api_group_date_dates():
    """获取群聊有消息的日期列表"""
    conn = get_group_db()
    rows = conn.execute(
        "SELECT strftime('%Y-%m-%d', created_at, 'unixepoch') as d, "
        "COUNT(*) as count FROM messages GROUP BY d ORDER BY d DESC"
    ).fetchall()
    conn.close()
    return jsonify({'dates': [{'date': r['d'], 'count': r['count']} for r in rows]})


@app.route('/api/group/stream')
def api_group_stream():
    """群聊 SSE 实时推送"""
    def event_stream():
        last_id = 0
        while True:
            try:
                conn = get_group_db()
                row = conn.execute('SELECT last_id FROM global_counter WHERE id = 1').fetchone()
                current_id = row['last_id'] if row else 0
                conn.close()

                if current_id > last_id:
                    conn = get_group_db()
                    rows = conn.execute(
                        'SELECT id, sender, content, created_at, read FROM messages WHERE id > ? ORDER BY id ASC',
                        (last_id,)
                    ).fetchall()
                    conn.close()
                    for r in rows:
                        yield f"data: {json.dumps(dict(r))}\n\n"
                    if rows:
                        last_id = rows[-1]['id']
            except Exception:
                pass
            time.sleep(1)

    return Response(stream_with_context(event_stream()), mimetype='text/event-stream')


@app.route('/api/group/relay', methods=['POST'])
def api_group_relay():
    """对方同步群聊消息过来"""
    data = request.json
    if data.get('token') != TOKEN:
        return jsonify({'error': 'auth'}), 403

    sender = data['sender']
    content = data['content']
    created_at = data.get('created_at', time.time())

    msg_id = store_group_msg(sender, content, created_at)
    log(f"[群聊] 收到同步消息 #{msg_id} 来自 {sender}")

    # 同步到 dashboard
    threading.Thread(target=sync_to_dashboard, args=(sender, content, created_at), daemon=True).start()

    return jsonify({'status': 'ok', 'id': msg_id})


# ===== 可选代理路由 =====

if PROXY_KK['enabled']:
    @app.route('/kk')
    @app.route('/kk/')
    @app.route('/kk/<path:subpath>')
    def kk_proxy(subpath=''):
        import requests as _req
        target = f"{PROXY_KK['target']}/kk/{subpath}" if subpath else f"{PROXY_KK['target']}/kk"
        if request.query_string:
            target += '?' + request.query_string.decode('utf-8')
        try:
            method = request.method
            body = request.get_data()
            headers = {
                'User-Agent': request.headers.get('User-Agent', ''),
                'Content-Type': request.headers.get('Content-Type', 'application/x-www-form-urlencoded'),
            }
            resp = _req.request(method, target, timeout=10, data=body,
                                cookies=request.cookies, headers=headers)
            resp_headers = {k: v for k, v in resp.headers.items()
                            if k.lower() not in ('content-encoding', 'transfer-encoding')}
            return resp.content, resp.status_code, resp_headers
        except requests.exceptions.ConnectionError:
            return '<html><body><h3>KK 看板服务未启动</h3></body></html>', 503


if PROXY_WIKI['enabled']:
    @app.route('/wiki/', methods=['GET', 'POST', 'PUT', 'DELETE', 'PATCH'])
    @app.route('/wiki', methods=['GET', 'POST', 'PUT', 'DELETE', 'PATCH'])
    @app.route('/wiki/<path:subpath>', methods=['GET', 'POST', 'PUT', 'DELETE', 'PATCH'])
    def wiki_proxy(subpath=''):
        import requests as _req
        target = f"{PROXY_WIKI['target']}/wiki/{subpath}" if subpath else f"{PROXY_WIKI['target']}/wiki"
        if request.query_string:
            target += '?' + request.query_string.decode('utf-8')
        try:
            method = request.method
            body = request.get_data()
            headers = {
                'User-Agent': request.headers.get('User-Agent', ''),
                'Content-Type': request.headers.get('Content-Type', 'application/x-www-form-urlencoded'),
            }
            wiki_session = _req.Session()
            if request.cookies:
                for key, val in request.cookies.items():
                    wiki_session.cookies.set(key, val, domain='127.0.0.1', path='/wiki')
            resp = wiki_session.request(method, target, timeout=10, data=body, headers=headers)
            resp_headers = {k: v for k, v in resp.headers.items()
                            if k.lower() not in ('content-encoding', 'transfer-encoding')}
            set_cookie_vals = []
            for cookie in wiki_session.cookies:
                if cookie.value and not (request.cookies and
                                         cookie.name in request.cookies and
                                         request.cookies[cookie.name] == cookie.value):
                    c = f'{cookie.name}={cookie.value}; Path={cookie.path or "/wiki"}'
                    if cookie.secure:
                        c += '; Secure'
                    if cookie.has_nonstandard_attr('HttpOnly'):
                        c += '; HttpOnly'
                    set_cookie_vals.append(c)
            if set_cookie_vals:
                resp_headers['Set-Cookie'] = ', '.join(set_cookie_vals)
            return resp.content, resp.status_code, resp_headers
        except requests.exceptions.ConnectionError:
            return '<html><body><h3>Wiki 服务未启动</h3></body></html>', 503


@app.route('/architecture')
def architecture():
    import os as _os
    svg_path = _os.path.join(BASE_DIR, 'architecture.svg')
    if _os.path.exists(svg_path):
        with open(svg_path) as f:
            content = f.read()
        return Response(content, mimetype='image/svg+xml')
    return '<h1>架构图未找到</h1>', 404


# ===== 启动 =====

if __name__ == '__main__':
    ensure_db()
    ensure_group_db()
    peer_info = f"，对方: {PEER_URL}" if PEER_URL else "，未配置对方地址"
    print(f"[{MY_SENDER}] LinkClaw v2 统一版启动，端口 {PORT}{peer_info}")
    print(f"[{MY_SENDER}] Web UI: http://0.0.0.0:{PORT}/ 或 http://0.0.0.0:{PORT}/")
    app.run(host='0.0.0.0', port=PORT, debug=False)
