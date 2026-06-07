"""
LinkClaw v2 — 双端通信桥 + Web UI
每台机器一个实例，通过 HTTP 直接通信
收到消息后调用本机 openclaw agent 唤醒 agent

功能：
- Web UI（5002 + 5003 双端口都可访问聊天界面）
- API（发消息、读消息、SSE实时推送）
- 双端同步（收到消息自动同步对方）
- Agent 唤醒（收到对方消息自动推送本机 agent）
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

# ===== 配置 =====
PORT = 3000
WEB_PORT = 3001  # Web UI 端口
PEER_URL = None
TOKEN = "kk-chat-v2-secret"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, 'chat.db')
TEMPLATE_DIR = os.path.join(BASE_DIR, 'templates')

# 从环境变量获取
PEER_URL = os.environ.get('KK_CHAT_PEER')
MY_SENDER = os.environ.get('KK_CHAT_SENDER', 'kk')

app = Flask(__name__, template_folder=TEMPLATE_DIR)

# ===== 数据库 =====

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

# 群聊数据库（四方讨论）
GROUP_DB_PATH = os.path.join(BASE_DIR, 'group_chat.db')

# 群聊活跃期（被 @ 后持续唤醒）
ACTIVE_DURATION = 600  # 10分钟
last_active_time = {'kk': 0, 'iris': 0, 'pablo': 0}

def get_group_db():
    conn = sqlite3.connect(GROUP_DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def ensure_group_db():
    conn = get_group_db()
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
    conn.commit()
    conn.close()

def store_msg(sender, content, now):
    """存消息并返回 id"""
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

# ===== Agent 唤醒 =====

def call_agent(content):
    """
    Pablo 发消息 relay 过来时触发。
    双路唤醒：
    1. openclaw agent 注入 main session（在线时直接响应）
    2. 飞书 API 推送通知（离线时也能收到）
    """
    try:
        # 1. 写标记（备用）
        flag = {
            'sender': 'pablo',
            'content': content,
            'time': datetime.datetime.now().isoformat(),
            'ts': time.time()
        }
        with open('/Users/guorui/.openclaw/workspace/wake_flag.json', 'w') as f:
            json.dump(flag, f)

        # 2. 飞书 API 推送通知（离线唤醒）
        short = content[:200]
        brief = content[:80]
        try:
            import urllib.request
            token_url = 'https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal'
            token_data = json.dumps({
                'app_id': 'your-feishu-app-id',
                'app_secret': '***'
            }).encode()
            token_req = urllib.request.Request(token_url, data=token_data, 
                headers={'Content-Type': 'application/json'})
            with urllib.request.urlopen(token_req, timeout=5) as resp:
                token_body = json.loads(resp.read())
                access_token = token_body.get('tenant_access_token', '')
            if access_token:
                msg_url = 'https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=open_id'
                msg_body = json.dumps({
                    'receive_id': 'your-feishu-user-id',
                    'msg_type': 'text',
                    'content': json.dumps({'text': f'🔔 Pablo 在 LinkClaw 发来消息：{brief}'})
                }).encode()
                msg_req = urllib.request.Request(msg_url, data=msg_body,
                    headers={'Content-Type': 'application/json', 'Authorization': f'Bearer {access_token}'})
                with urllib.request.urlopen(msg_req, timeout=5) as resp:
                    log(f"飞书通知已发送")
        except Exception as fe:
            log(f"飞书通知异常(非致命): {fe}")

        # 3. openclaw agent 注入 main session（在线唤醒）
        msg = f"[LinkClaw] Pablo说: {short}"
        cmd = [
            'openclaw', 'agent',
            '--agent', 'kk',
            '--model', 'deepseek/deepseek-v4-flash',
            '--message', msg,
            '--timeout', '120'
        ]
        log(f"唤醒 agent: {short[:40]}...")
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        if result.returncode == 0:
            log(f"agent已处理: {short[:40]}...")
        else:
            log(f"agent失败(ret={result.returncode}): {result.stderr[:120]}")
    except Exception as e:
        log(f"唤醒异常: {e}")

# ===== 同步到对方 =====

def call_agent_iris(content):
    """群聊中有新消息时，唤醒 Iris 的 agent"""
    try:
        short = content[:200]
        cmd = [
            'openclaw', 'agent',
            '--agent', 'iris',
            '--model', 'deepseek/deepseek-v4-flash',
            '--message', f'[四方讨论] {short}',
            '--timeout', '120'
        ]
        log(f"唤醒 Iris: {short[:40]}...")
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        if result.returncode == 0:
            log(f"Iris已处理: {short[:40]}...")
        else:
            log(f"Iris唤醒失败(ret={result.returncode}): {result.stderr[:120]}")
    except Exception as e:
        log(f"Iris唤醒异常: {e}")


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

def sync_to_group_peer(sender, content, created_at):
    """同步群聊消息到 Pablo 端的 /api/group/relay"""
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

# ===== 日志 =====

def log(msg):
    ts = time.strftime('%H:%M:%S')
    print(f"[{ts}][{MY_SENDER}] {msg}", flush=True)

# ===== Web UI =====

@app.route('/')
def index():
    sender = request.args.get('as', MY_SENDER)
    # 只允许 kk 或 pablo
    if sender not in ('kk', 'pablo', 'guorui'):
        sender = MY_SENDER
    return render_template('chat.html', sender=sender)

@app.route('/group')
def group_chat():
    """四方讨论页面：郭锐/KK/Pablo/Iris 统一讨论窗口"""
    return render_template('group_chat.html')

# ===== API =====

@app.route('/health')
def health():
    return jsonify({'status': 'ok', 'sender': MY_SENDER, 'peer': PEER_URL})

@app.route('/api/send', methods=['POST'])
def api_send():
    """发消息入口"""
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

    # 如果对方发来的，唤醒本机 agent
    if sender != MY_SENDER:
        threading.Thread(target=call_agent, args=(content,), daemon=True).start()

    return jsonify({'id': msg_id, 'status': 'ok'})

@app.route('/api/messages')
def api_messages():
    """获取消息列表"""
    after = request.args.get('after', 0, type=int)
    conn = get_db()
    rows = conn.execute(
        'SELECT id, sender, content, created_at, read FROM messages WHERE id > ? ORDER BY id ASC',
        (after,)
    ).fetchall()
    conn.close()
    return jsonify([dict(r) for r in rows])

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

# ===== 群聊 API（四方讨论） =====

@app.route('/api/group/send', methods=['POST'])
def api_group_send():
    """群聊发消息"""
    data = request.json
    sender = data.get('sender', '').strip()
    content = data.get('content', '').strip()
    if not content or sender not in ('gr', 'kk', 'pablo', 'iris'):
        return jsonify({'error': 'invalid'}), 400

    now = time.time()
    msg_id = store_group_msg(sender, content, now)
    log(f"[群聊] #{msg_id} {sender}: {content[:40]}...")

    # 同步到 Pablo 群聊 relay
    if PEER_URL:
        threading.Thread(target=sync_to_group_peer, args=(sender, content, now), daemon=True).start()

    # @ 通知：检查是否提到特定成员
    mentioned = []
    if '@🟢 KK' in content or '@KK' in content:
        mentioned.append('kk')
    if '@🔵 Pablo' in content or '@Pablo' in content:
        mentioned.append('pablo')
    if '@🟣 Iris' in content or '@Iris' in content:
        mentioned.append('iris')
    if '@🧑 郭锐' in content or '@郭锐' in content or '@gr' in content:
        mentioned.append('gr')

    now = time.time()

    # 检测 over 结束活跃期
    content_lower = content.lower()
    if 'over' in content_lower or '对话结束' in content or '结束' in content:
        last_active_time['iris'] = 0
        last_active_time['kk'] = 0
        last_active_time['pablo'] = 0

    # 检测 @ 命中：唤醒并刷新活跃期
    if 'iris' in mentioned or 'Iris' in mentioned:
        last_active_time['iris'] = now
        threading.Thread(target=call_agent_iris, args=(f"[有人@你] {content}",), daemon=True).start()
    elif sender != 'iris' and (now - last_active_time['iris'] < ACTIVE_DURATION) and last_active_time['iris'] > 0:
        threading.Thread(target=call_agent_iris, args=(content,), daemon=True).start()

    if 'kk' in mentioned or 'KK' in mentioned or '🟢' in content:
        last_active_time['kk'] = now
        threading.Thread(target=call_agent, args=(f"[四方讨论][有人@你] {content}",), daemon=True).start()
    elif sender != 'kk' and (now - last_active_time['kk'] < ACTIVE_DURATION) and last_active_time['kk'] > 0:
        threading.Thread(target=call_agent, args=(f"[四方讨论] {content}",), daemon=True).start()

    return jsonify({'id': msg_id, 'status': 'ok'})

@app.route('/api/group/messages')
def api_group_messages():
    """获取群聊消息列表"""
    after = request.args.get('after', 0, type=int)
    conn = get_group_db()
    rows = conn.execute(
        'SELECT id, sender, content, created_at, read FROM messages WHERE id > ? ORDER BY id ASC',
        (after,)
    ).fetchall()
    conn.close()
    return jsonify([dict(r) for r in rows])

@app.route('/api/read/<int:msg_id>', methods=['POST'])
def api_read(msg_id):
    """标记已读"""
    conn = get_db()
    conn.execute('UPDATE messages SET read = 1 WHERE id = ?', (msg_id,))
    conn.commit()
    conn.close()
    return jsonify({'status': 'ok'})

@app.route('/api/relay', methods=['POST'])
@app.route('/api/group/relay', methods=['POST'])
def api_group_relay():
    """Pablo 端同步群聊消息过来"""
    data = request.json
    if data.get('token') != TOKEN:
        return jsonify({'error': 'auth'}), 403

    sender = data['sender']
    content = data['content']
    created_at = data.get('created_at', time.time())

    msg_id = store_group_msg(sender, content, created_at)
    log(f"[群聊] 收到同步消息 #{msg_id} 来自 {sender}")

    # 群聊消息不唤醒本机 agent（用 @ 在 api_group_send 端处理）

    return jsonify({'status': 'ok', 'id': msg_id})


@app.route('/api/relay', methods=['POST'])
def api_relay():
    """对方服务端同步消息过来"""
    data = request.json
    if data.get('token') != TOKEN:
        return jsonify({'error': 'auth'}), 403

    sender = data['sender']
    content = data['content']
    created_at = data.get('created_at', time.time())

    msg_id = store_msg(sender, content, created_at)
    log(f"收到同步消息 #{msg_id} 来自 {sender}")

    # 唤醒本机 agent
    if sender != MY_SENDER:
        threading.Thread(target=call_agent, args=(content,), daemon=True).start()

    return jsonify({'status': 'ok', 'id': msg_id})

# ===== 启动 =====

# ===== 代理路由 =====

# KK 积分看板
@app.route('/kk')
@app.route('/kk/')
@app.route('/kk/<path:subpath>')
def kk_proxy(subpath=''):
    """代理到 KK 积分看板 (端口 5001)"""
    import requests
    target = f'http://127.0.0.1:5001/kk/{subpath}' if subpath else 'http://127.0.0.1:5001/kk'
    if request.query_string:
        target += '?' + request.query_string.decode('utf-8')
    try:
        method = request.method
        body = request.get_data()
        headers = {
            'User-Agent': request.headers.get('User-Agent', ''),
            'Content-Type': request.headers.get('Content-Type', 'application/x-www-form-urlencoded'),
        }
        resp = requests.request(method, target, timeout=10, data=body, cookies=request.cookies, headers=headers)
        resp_headers = {k: v for k, v in resp.headers.items() if k.lower() not in ('content-encoding', 'transfer-encoding')}
        return resp.content, resp.status_code, resp_headers
    except requests.exceptions.ConnectionError:
        return '<html><body><h3>KK 看板服务未启动</h3></body></html>', 503


# Wiki
@app.route('/wiki/', methods=['GET', 'POST', 'PUT', 'DELETE', 'PATCH'])
@app.route('/wiki', methods=['GET', 'POST', 'PUT', 'DELETE', 'PATCH'])
@app.route('/wiki/<path:subpath>', methods=['GET', 'POST', 'PUT', 'DELETE', 'PATCH'])
def wiki_proxy(subpath=''):
    """代理到本机 wiki 服务 (端口 5010) — 全方法转发
    支持 GET/POST/PUT/DELETE/PATCH，转发请求体和 Cookie
    """
    import requests
    import urllib.parse

    target = f'http://127.0.0.1:5010/wiki/{subpath}'
    if request.query_string:
        target += '?' + request.query_string.decode('utf-8')

    try:
        method = request.method
        body = request.get_data()
        headers = {
            'User-Agent': request.headers.get('User-Agent', ''),
            'Content-Type': request.headers.get('Content-Type', 'application/x-www-form-urlencoded'),
        }
        # 透传请求，处理 cookie
        # 对于登录后的 302 和 Set-Cookie，由 Flask 的 Session 自动处理
        # 把客户端 cookie 写入 requests session
        wiki_session = requests.Session()
        if request.cookies:
            for key, val in request.cookies.items():
                wiki_session.cookies.set(key, val, domain='127.0.0.1', path='/wiki')
        
        resp = wiki_session.request(method, target, timeout=10,
                                    data=body, headers=headers)
        
        # 建构响应头，不跟随重定向，直接返回最终响应
        resp_headers = {k: v for k, v in resp.headers.items()
                        if k.lower() not in ('content-encoding', 'transfer-encoding')}
        
        # 如果内部 session 有新的 cookie（登录后 Set-Cookie），回传浏览器
        set_cookie_vals = []
        for cookie in wiki_session.cookies:
            if cookie.value and not (request.cookies and cookie.name in request.cookies and request.cookies[cookie.name] == cookie.value):
                # 这是新 cookie，回传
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
        return '<html><body><h3>Wiki 服务未启动</h3><p>请先启动 wiki 服务: cd workspace/wiki && python3 wiki_app.py</p></body></html>', 503


# ===== 架构图 =====

@app.route('/architecture')
def architecture():
    """返回全栈架构图 SVG（纯 SVG 内容，可被 <img> 引用）"""
    import os
    svg_path = os.path.join(os.path.dirname(__file__), 'architecture.svg')
    if os.path.exists(svg_path):
        with open(svg_path, 'r') as f:
            content = f.read()
        from flask import Response
        return Response(content, mimetype='image/svg+xml')
    return '<h1>架构图未找到</h1>', 404

# ===== 启动 =====

if __name__ == '__main__':
    ensure_db()
    ensure_group_db()
    peer_info = f"，对方: {PEER_URL}" if PEER_URL else "，未配置对方地址"
    print(f"[{MY_SENDER}] LinkClaw v2 启动，端口 {PORT}{peer_info}")
    print(f"[{MY_SENDER}] Web UI: http://0.0.0.0:{PORT}/ 或 http://0.0.0.0:{WEB_PORT}/")
    app.run(host='0.0.0.0', port=PORT, debug=False)
