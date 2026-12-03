#!/usr/bin/env python3
"""
知识星球帖子抓取工具 v2 — Playwright 浏览器 + SQLite 去重 + 增量更新。
用法:
  python zsxq_fetcher.py --list                       # 列出星球
  python zsxq_fetcher.py -g "数局"                     # 全量抓取
  python zsxq_fetcher.py -g "数局" --incremental       # 只抓新帖
  python zsxq_fetcher.py -g "数局" --download-files    # 含附件下载
"""

import json, os, re, sys, time, argparse, base64, sqlite3, tempfile
from urllib.parse import unquote
from datetime import datetime, timezone
from pathlib import Path
from playwright.sync_api import sync_playwright

BASE_URL = "https://api.zsxq.com/v2"
DATA_DIR = Path(__file__).parent / "data"
CONFIG_PATH = Path(__file__).parent / "config.json"
DATA_DIR = Path(__file__).parent / "data"
DB_PATH = DATA_DIR / "zsxq.db"
DB_PATH = DATA_DIR / "zsxq.db"
INTERVAL = 1.5
# Auto-detect Playwright Chromium, system Chrome, or let Playwright decide
def _find_chrome():
    """Return a Chromium executable path, or None to use Playwright's default."""
    import glob as _glob
    import shutil

    # Explicit override wins (also honoured by Playwright itself)
    for env in ("CHROME_PATH", "PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH"):
        path = os.environ.get(env)
        if path and os.path.exists(path):
            return path

    # Playwright-managed browsers
    bases = [
        os.environ.get("PLAYWRIGHT_BROWSERS_PATH"),
        os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser("~")), "ms-playwright"),
        os.path.join(os.path.expanduser("~"), ".cache", "ms-playwright"),
        os.path.join(os.path.expanduser("~"), "Library", "Caches", "ms-playwright"),
    ]
    patterns = [
        os.path.join("chromium-*", "chrome-win*", "chrome.exe"),
        os.path.join("chromium-*", "chrome-mac*", "Chromium.app", "Contents", "MacOS", "Chromium"),
        os.path.join("chromium-*", "chrome-linux*", "chrome"),
    ]
    candidates = []
    for base in bases:
        if not base:
            continue
        for pattern in patterns:
            candidates.extend(_glob.glob(os.path.join(base, pattern)))
    if candidates:
        return sorted(candidates)[-1]

    # System-installed Chrome/Chromium
    for name in ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser"):
        path = shutil.which(name)
        if path:
            return path
    for path in (
        "/usr/bin/google-chrome",
        "/usr/bin/google-chrome-stable",
        "/usr/bin/chromium",
        "/usr/bin/chromium-browser",
        "/opt/google/chrome/chrome",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
    ):
        if os.path.exists(path):
            return path

    return None

CHROME_PATH = _find_chrome()


# ═══════════════════════════════════════════════════════
# 数据库
# ═══════════════════════════════════════════════════════

def init_db():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS topics (
            topic_id TEXT PRIMARY KEY,
            group_id TEXT NOT NULL,
            group_name TEXT NOT NULL,
            create_time TEXT NOT NULL,
            type TEXT,
            title TEXT,
            author TEXT,
            text TEXT,
            images TEXT,
            files TEXT,
            tags TEXT,
            likes_count INTEGER DEFAULT 0,
            comments_count INTEGER DEFAULT 0,
            readings_count INTEGER DEFAULT 0,
            rewards_count INTEGER DEFAULT 0,
            raw_json TEXT,
            fetched_at TEXT DEFAULT (datetime('now'))
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fetch_state (
            group_id TEXT PRIMARY KEY,
            last_topic_time TEXT,
            last_fetch_at TEXT DEFAULT (datetime('now')),
            total_fetched INTEGER DEFAULT 0
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS downloaded_files (
            file_id TEXT PRIMARY KEY,
            topic_id TEXT NOT NULL,
            group_id TEXT NOT NULL,
            name TEXT,
            size INTEGER,
            saved_path TEXT,
            downloaded_at TEXT DEFAULT (datetime('now'))
        )
    """)
    # 兼容旧库：补 tags 列，并从 raw_json 回填已入库帖子的标签
    cols = {row[1] for row in conn.execute("PRAGMA table_info(topics)")}
    if "tags" not in cols:
        conn.execute("ALTER TABLE topics ADD COLUMN tags TEXT")
    for tid, raw in conn.execute(
        "SELECT topic_id, raw_json FROM topics WHERE tags IS NULL"
    ).fetchall():
        try:
            tags = extract_hashtags(json.loads(raw))
        except (TypeError, ValueError):
            tags = []
        conn.execute("UPDATE topics SET tags=? WHERE topic_id=?",
                     (json.dumps(tags, ensure_ascii=False), tid))
    conn.commit()
    return conn


def topic_exists(conn, topic_id):
    return conn.execute("SELECT 1 FROM topics WHERE topic_id=?", (str(topic_id),)).fetchone() is not None


def save_topic(conn, topic, group_id, group_name):
    d = topic_to_dict(topic)
    conn.execute("""
        INSERT OR IGNORE INTO topics
        (topic_id, group_id, group_name, create_time, type, title, author, text,
         images, files, tags, likes_count, comments_count, readings_count, rewards_count, raw_json)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (
        str(d["topic_id"]), str(group_id), group_name, str(d["create_time"]),
        d["type"], d["title"], d["author"], d["text"],
        json.dumps(d["images"], ensure_ascii=False),
        json.dumps(d["files"], ensure_ascii=False),
        json.dumps(d["tags"], ensure_ascii=False),
        d["likes_count"], d["comments_count"], d["readings_count"], d["rewards_count"],
        json.dumps(topic, ensure_ascii=False),
    ))


def get_last_fetch_time(conn, group_id):
    row = conn.execute(
        "SELECT last_topic_time FROM fetch_state WHERE group_id=?", (str(group_id),)
    ).fetchone()
    return row[0] if row else None


def update_fetch_state(conn, group_id, latest_time, count):
    conn.execute("""
        INSERT INTO fetch_state (group_id, last_topic_time, last_fetch_at, total_fetched)
        VALUES (?,?,datetime('now'),?)
        ON CONFLICT(group_id) DO UPDATE SET
            last_topic_time=excluded.last_topic_time,
            last_fetch_at=excluded.last_fetch_at,
            total_fetched=fetch_state.total_fetched + excluded.total_fetched
    """, (str(group_id), latest_time, count))
    conn.commit()


def file_already_downloaded(conn, file_id):
    return conn.execute(
        "SELECT 1 FROM downloaded_files WHERE file_id=?", (str(file_id),)
    ).fetchone() is not None


def mark_file_downloaded(conn, file_id, topic_id, group_id, name, size, path):
    conn.execute(
        "INSERT OR IGNORE INTO downloaded_files (file_id, topic_id, group_id, name, size, saved_path) VALUES (?,?,?,?,?,?)",
        (str(file_id), str(topic_id), str(group_id), name, size, path),
    )


# ═══════════════════════════════════════════════════════
# 工具函数
# ═══════════════════════════════════════════════════════

def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def sanitize_name(name):
    return re.sub(r'[\\/:*?"<>|]', "_", name)


def _fmt_time(ts):
    if ts is None: return "?"
    if isinstance(ts, (int, float)):
        return datetime.fromtimestamp(ts / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
    if isinstance(ts, str):
        ts = ts.replace("Z", "+00:00")
        try:
            return datetime.fromisoformat(ts).strftime("%Y-%m-%d %H:%M")
        except ValueError:
            return ts[:19] if len(ts) >= 19 else str(ts)
    return str(ts)


# ═══════════════════════════════════════════════════════
# API
# ═══════════════════════════════════════════════════════

def api_fetch(page, path, params=None, retries=3):
    url = f"{BASE_URL}{path}"
    if params:
        url += "?" + "&".join(f"{k}={v}" for k, v in params.items())
    for attempt in range(retries):
        resp = page.evaluate("""
            async (url) => {
                const r = await fetch(url, { credentials: "include" });
                return await r.json();
            }
        """, url)
        if resp.get("succeeded", True):
            return resp.get("resp_data", resp)
        code = resp.get("code", 0)
        if code == 1059:
            wait = (attempt + 1) * 5
            print(f"    (限流 {wait}s...)")
            time.sleep(wait)
        elif code == 1007:
            return None
        else:
            raise RuntimeError(f"API {resp}")
    raise RuntimeError(f"API 重试耗尽: {resp}")


def list_groups(page):
    return api_fetch(page, "/groups").get("groups", [])


def fetch_topics(page, group_id, end_time=None, count=20):
    params = {"scope": "all", "count": count}
    if end_time:
        params["end_time"] = end_time
    data = api_fetch(page, f"/groups/{group_id}/topics", params)
    if data is None:
        return [], None
    return data.get("topics", []), data.get("next_end_time")


def fetch_group_menus(page, group_id):
    data = api_fetch(page, f"/groups/{group_id}/menus")
    if not data:
        return []
    return data.get("menus", [])


def resolve_menu_tags(menus, wanted):
    """把 --tag 的名字映射成菜单里的 hashtag_id，返回 (feeds, missing)。"""
    index = {}
    for menu in menus:
        if menu.get("preset"):
            continue
        hashtag = menu.get("hashtag") or {}
        hashtag_id = hashtag.get("hashtag_id")
        title = str(menu.get("title", "")).strip().strip("#").strip()
        if hashtag_id and title:
            index[title.casefold()] = (title, hashtag_id)
    feeds, missing = [], []
    for name in wanted:
        hit = index.get(name.casefold())
        if hit:
            feeds.append(hit)
        else:
            missing.append(name)
    return feeds, missing


def fetch_hashtag_topics(page, hashtag_id, count=20, end_time=None):
    params = {"count": count}
    if end_time:
        params["end_time"] = end_time
    data = api_fetch(page, f"/hashtags/{hashtag_id}/topics", params)
    if data is None:
        return [], None
    return data.get("topics", []), data.get("next_end_time")


def fetch_download_url(page, file_id):
    resp = api_fetch(page, f"/files/{file_id}/download_url")
    if resp:
        return resp.get("download_url", "")
    return ""


# ═══════════════════════════════════════════════════════
# 内容提取
# ═══════════════════════════════════════════════════════

HASHTAG_ELEMENT_RE = re.compile(r'<e\b[^>]*>', re.I)
HASHTAG_TITLE_RE = re.compile(r'title="([^"]*)"', re.I)


def _topic_content(topic):
    return topic.get("talk") or topic.get("question") or topic.get("task") or topic.get("solution") or {}


def extract_hashtags(topic):
    """提取知识星球正文里的 #话题标签（<e type="hashtag">），返回去重后的名字列表。"""
    text = _topic_content(topic).get("text", "") or ""
    tags = []
    for element in HASHTAG_ELEMENT_RE.findall(text):
        if 'type="hashtag"' not in element.lower():
            continue
        match = HASHTAG_TITLE_RE.search(element)
        if not match:
            continue
        name = unquote(match.group(1)).strip().strip("#").strip()
        if name and name not in tags:
            tags.append(name)
    return tags


def render_hashtags(text):
    """把正文里的 <e type="hashtag" .../> 转成可读的 #标签，其他富文本元素保持原样。"""
    def repl(match):
        element = match.group(0)
        if 'type="hashtag"' not in element.lower():
            return element
        title = HASHTAG_TITLE_RE.search(element)
        return unquote(title.group(1)).strip() if title else element
    return HASHTAG_ELEMENT_RE.sub(repl, text or "")


def topic_matches_tags(topic, wanted):
    """wanted 为空时不过滤；否则帖子只要包含其中一个标签即匹配。"""
    if not wanted:
        return True
    have = {t.casefold() for t in extract_hashtags(topic)}
    return any(w.casefold() in have for w in wanted)


UNCATEGORIZED_TAG = "_未分类"


def classify_tag(topic, priority=None):
    """按优先级列表归类；没有命中列表中任何标签的，统一归入 _未分类。"""
    tags = extract_hashtags(topic)
    if not tags:
        return UNCATEGORIZED_TAG
    have = {t.casefold() for t in tags}
    for name in priority or []:
        key = name.strip().lstrip("#").strip()
        if not key:
            continue
        k = key.casefold()
        # 允许列表项是标签前缀，例如 "国仪公司" 匹配 "国仪公司：高端仪器兑现"
        if any(t == k or t.startswith(k) for t in have):
            return key
    return UNCATEGORIZED_TAG


def parse_tag_list(values):
    """把 --tag/--tag-priority（可重复、可逗号分隔、可带 #）统一成去重列表。"""
    result = []
    for value in values or []:
        for part in str(value).split(","):
            part = part.strip().lstrip("#").strip()
            if part and part not in result:
                result.append(part)
    return result


def resolve_tag_priority(config, group_id, group_name):
    """按 group 读取 Markdown 标签优先级，兼容原来的全局列表写法。

    tag_priority 可以是列表（全局），也可以是按 group_id / group 名称索引的对象，
    找不到时回退到 _default（也接受 default / *）。
    """
    raw = config.get("tag_priority")
    if isinstance(raw, dict):
        wanted = {str(group_id).casefold(), str(group_name).casefold()}
        for key, value in raw.items():
            if str(key).casefold() in wanted:
                return parse_tag_list(value)
        for key in ("_default", "default", "*"):
            if key in raw:
                return parse_tag_list(raw[key])
        return []
    return parse_tag_list(raw)


def extract_author(topic):
    author = topic.get("author") or {}
    if author.get("name"): return author["name"]
    for key in ("talk", "question", "task", "solution"):
        block = topic.get(key) or {}
        owner = block.get("owner") or {}
        if owner.get("name"): return owner["name"]
    return ""


def extract_topic_text(topic):
    content = _topic_content(topic)
    text = content.get("text", "")
    images = [img.get("large", {}).get("url") or img.get("original", {}).get("url", "")
              for img in content.get("images", [])]
    files = [{"name": f.get("name", ""), "url": f.get("url", "")} for f in content.get("files", [])]
    return text, images, files


def extract_files_detail(topic):
    content = _topic_content(topic)
    return [{"file_id": f.get("file_id"), "name": f.get("name", ""), "size": f.get("size", 0)}
            for f in content.get("files", [])]


def topic_to_dict(topic):
    text, images, files = extract_topic_text(topic)
    return {
        "topic_id": topic.get("topic_id"), "type": topic.get("type"),
        "title": topic.get("title", ""), "create_time": topic.get("create_time"),
        "text": text, "images": images, "files": files,
        "tags": extract_hashtags(topic),
        "likes_count": topic.get("likes_count", 0),
        "comments_count": topic.get("comments_count", 0),
        "readings_count": topic.get("readings_count", 0),
        "rewards_count": topic.get("rewards_count", 0),
        "author": extract_author(topic),
    }


# ═══════════════════════════════════════════════════════
# 存储
# ═══════════════════════════════════════════════════════

def save_markdown(topics, group_id, group_name, tag_priority=None):
    md_root = DATA_DIR / sanitize_name(f"{group_id}_{group_name}") / "md"
    for t in topics:
        dd = topic_to_dict(t)
        category = sanitize_name(classify_tag(t, tag_priority)) or UNCATEGORIZED_TAG
        d = md_root / category
        d.mkdir(parents=True, exist_ok=True)
        ts = dd["create_time"]
        dp = _fmt_time(ts).replace("-", "")[:8] if ts else "nodate"
        path = d / f"{dp}_{dd['topic_id']}.md"
        if not path.exists():
            with open(path, "w", encoding="utf-8") as f:
                f.write(_to_markdown(dd, group_name))


def _to_markdown(d, group_name):
    lines = [
        f"# {d['title']}", "",
        f"- **作者**: {d['author']}", f"- **时间**: {_fmt_time(d['create_time'])}",
        f"- **类型**: {d['type']}",
    ]
    if d.get("tags"):
        lines.append("- **标签**: " + " ".join(f"#{t}" for t in d["tags"]))
    lines += [
        f"- **点赞**: {d['likes_count']} | **评论**: {d['comments_count']} | **阅读**: {d['readings_count']}",
        f"- **星球**: {group_name}", "", "---", "", render_hashtags(d["text"]),
    ]
    if d["images"]:
        lines += ["", "## 图片"] + [f"![]({u})" for u in d["images"]]
    if d["files"]:
        lines += ["", "## 附件"] + [f"- [{x['name']}]" for x in d["files"]]
    return "\n".join(lines)


def save_jsonl(topics, group_id, group_name):
    d = DATA_DIR / sanitize_name(f"{group_id}_{group_name}")
    d.mkdir(parents=True, exist_ok=True)
    p = d / "topics.jsonl"
    existing = set()
    if p.exists():
        with open(p, "r", encoding="utf-8") as f:
            for line in f:
                try:
                    existing.add(json.loads(line)["topic_id"])
                except: pass
    with open(p, "a", encoding="utf-8") as f:
        for t in topics:
            tid = str(t.get("topic_id"))
            if tid not in existing:
                f.write(json.dumps(topic_to_dict(t), ensure_ascii=False) + "\n")
                existing.add(tid)


def download_file(page, download_url, save_path):
    resp = page.evaluate("""
        async (url) => {
            const r = await fetch(url);
            if (!r.ok) return null;
            const buf = await r.arrayBuffer();
            const bytes = new Uint8Array(buf);
            let binary = '';
            for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
            return btoa(binary);
        }
    """, download_url)
    if resp:
        with open(save_path, "wb") as f:
            f.write(base64.b64decode(resp))
        return os.path.getsize(save_path)
    return 0


def download_attachments(page, conn, group_id, group_name, topics, fetch_detail=False):
    """Download all not-yet-downloaded attachments into files/ as <topic_id>_<name>."""
    count = 0
    files_root = DATA_DIR / sanitize_name(f"{group_id}_{group_name}") / "files"
    for t in topics:
        tid = str(t.get("topic_id"))
        try:
            detail = t
            if fetch_detail:
                resp = api_fetch(page, f"/topics/{tid}")
                if resp is None:
                    continue
                detail = resp.get("topic", resp)
            for finfo in extract_files_detail(detail):
                if not finfo["file_id"]:
                    continue
                fid = str(finfo["file_id"])
                if file_already_downloaded(conn, fid):
                    continue
                dl_url = fetch_download_url(page, fid)
                if not dl_url:
                    continue
                files_root.mkdir(parents=True, exist_ok=True)
                fname = sanitize_name(finfo["name"]) or f"{fid}.bin"
                save_path = str(files_root / f"{tid}_{fname}")
                size = download_file(page, dl_url, save_path)
                if size:
                    count += 1
                    mark_file_downloaded(conn, fid, tid, group_id, finfo["name"], size, save_path)
                    print(f"    文件: {fname} ({size/1024:.0f} KB)")
                time.sleep(0.4)
        except Exception as e:
            print(f"    !文件失败 {tid}: {str(e)[:60]}")
    conn.commit()
    return count


def _resolve_existing(path_str):
    """Resolve a possibly-relative saved path against the common working roots."""
    p = Path(path_str)
    if p.is_absolute():
        return p if p.is_file() else None
    for root in (Path.cwd(), Path(__file__).resolve().parent.parent):
        cand = root / p
        if cand.is_file():
            return cand
    return None


def migrate_topic_dirs_to_flat(conn, group_id, group_name):
    """Move files/<topic_id>/<name> back to the flat files/<topic_id>_<name> layout."""
    files_root = DATA_DIR / sanitize_name(f"{group_id}_{group_name}") / "files"
    if not files_root.is_dir():
        return 0
    base = files_root.resolve()
    moved = 0
    rows = conn.execute(
        "SELECT file_id, topic_id, saved_path FROM downloaded_files WHERE group_id=?",
        (str(group_id),),
    ).fetchall()
    for file_id, topic_id, saved_path in rows:
        if not saved_path:
            continue
        src = _resolve_existing(saved_path)
        if src is None:
            continue
        src_res = src.resolve()
        # 只处理 files/<topic_id>/<name> 这一层
        if src_res.parent.parent != base or src_res.parent.name != str(topic_id):
            continue
        dst = files_root / f"{topic_id}_{src.name}"
        if dst.exists() and dst.resolve() != src_res:
            continue
        src.replace(dst)
        conn.execute("UPDATE downloaded_files SET saved_path=? WHERE file_id=?",
                     (str(dst), str(file_id)))
        moved += 1
    # 清掉空的帖子子目录
    for sub in files_root.iterdir():
        if sub.is_dir():
            try:
                sub.rmdir()
            except OSError:
                pass
    if moved:
        conn.commit()
    return moved


def migrate_markdown_layout(conn, group_id, group_name, tag_priority=None):
    """把 md/ 根目录或旧目录里的帖子移动到 md/<标签>/ 下。"""
    md_root = DATA_DIR / sanitize_name(f"{group_id}_{group_name}") / "md"
    if not md_root.is_dir():
        return 0
    index = {}
    for path in md_root.rglob("*.md"):
        match = re.search(r"_(\d+)\.md$", path.name)
        if match:
            index.setdefault(match.group(1), []).append(path)
    moved = 0
    for tid, raw in conn.execute(
        "SELECT topic_id, raw_json FROM topics WHERE group_id=?", (str(group_id),)
    ).fetchall():
        paths = index.get(str(tid))
        if not paths:
            continue
        try:
            topic = json.loads(raw)
        except (TypeError, ValueError):
            continue
        category = sanitize_name(classify_tag(topic, tag_priority)) or UNCATEGORIZED_TAG
        target_dir = md_root / category
        target_dir.mkdir(parents=True, exist_ok=True)
        for src in paths:
            if src.parent == target_dir:
                continue
            target = target_dir / src.name
            if target.exists():
                continue
            src.replace(target)
            moved += 1
    # 清理空目录（保留 md 根目录）
    for sub in sorted((p for p in md_root.rglob("*") if p.is_dir()),
                      key=lambda p: len(p.parts), reverse=True):
        try:
            sub.rmdir()
        except OSError:
            pass
    return moved


def pending_attachment_topics(conn, group_id):
    """Topics in the DB that still have attachments not yet downloaded."""
    pending = []
    for tid, raw in conn.execute(
        "SELECT topic_id, raw_json FROM topics WHERE group_id=?", (str(group_id),)
    ).fetchall():
        try:
            topic = json.loads(raw)
        except (TypeError, ValueError):
            continue
        files = [f for f in extract_files_detail(topic) if f.get("file_id")]
        if any(not file_already_downloaded(conn, str(f["file_id"])) for f in files):
            pending.append(topic)
    return pending


# ═══════════════════════════════════════════════════════
# 主流程
# ═══════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="知识星球帖子抓取工具 v2")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--group", "-g", type=str)
    parser.add_argument("--incremental", "-i", action="store_true", help="只抓新帖")
    parser.add_argument("--max-pages", type=int, default=0)
    parser.add_argument("--format", choices=["jsonl", "md", "both"], default="both")
    parser.add_argument("--download-files", action="store_true", help="下载附件 (PDF等)")
    parser.add_argument("--tag", action="append",
                        help="抓取指定标签下最新 20 条（可重复或逗号分隔），并导出/下载这些帖子")
    parser.add_argument("--tag-priority", action="append",
                        help="Markdown 分类标签优先级，可重复或逗号分隔；会覆盖本组的 config 配置")
    parser.add_argument("--headless", action="store_true")
    args = parser.parse_args()

    tag_filter = parse_tag_list(args.tag)

    config = load_config()
    cli_tag_priority = parse_tag_list(args.tag_priority)
    conn = init_db()

    with sync_playwright() as pw:
        browser = pw.chromium.launch_persistent_context(
            os.path.join(tempfile.gettempdir(), "zsxq-playwright-v2"),
            headless=args.headless,
            executable_path=CHROME_PATH,
            args=["--no-sandbox"],
            viewport={"width": 1280, "height": 800},
        )
        browser.add_cookies([
            {"name": "zsxq_access_token", "value": config["zsxq_access_token"], "domain": ".zsxq.com", "path": "/"},
            {"name": "zsxq_access_token", "value": config["zsxq_access_token"], "domain": "api.zsxq.com", "path": "/"},
        ])
        page = browser.pages[0] if browser.pages else browser.new_page()
        page.goto("https://wx.zsxq.com", wait_until="domcontentloaded", timeout=20000)
        page.wait_for_timeout(1500)

        # 列出星球
        print("[*] 获取星球列表...")
        groups = list_groups(page)
        print(f"  共 {len(groups)} 个星球:\n")
        for g in groups:
            fid = conn.execute("SELECT COUNT(*) FROM topics WHERE group_id=?", (str(g["group_id"]),)).fetchone()[0]
            last = get_last_fetch_time(conn, g["group_id"])
            info = f"已存{fid}条" if fid else "未抓取"
            if last: info += f", 上次:{last[:10]}"
            print(f"  ID: {g.get('group_id'):>14}    {g.get('name','?'):<12} [{info}]")
        if args.list:
            browser.close(); conn.close(); return

        # 选择目标
        target = None
        for g in groups:
            if args.group == str(g.get("group_id")) or args.group.lower() in g.get("name", "").lower():
                target = g; break
        if not target:
            print(f"[错误] 未找到: {args.group}"); browser.close(); conn.close(); sys.exit(1)

        group_id, group_name = target["group_id"], target["name"]

        # 本组的 Markdown 标签优先级；命令行 --tag-priority 优先
        tag_priority = cli_tag_priority or resolve_tag_priority(config, group_id, group_name)
        if tag_priority:
            print(f"[*] Markdown 标签优先级: {' > '.join(tag_priority)}")

        # 把之前 files/<topic_id>/<name> 的附件移回平铺的 files/<topic_id>_<name>
        moved = migrate_topic_dirs_to_flat(conn, group_id, group_name)
        if moved:
            print(f"[*] 附件已恢复平铺存放: 移动 {moved} 个文件")

        # Markdown 按标签分类：把已有的 md 移到 md/<标签>/ 下
        if args.format in ("md", "both"):
            moved = migrate_markdown_layout(conn, group_id, group_name, tag_priority)
            if moved:
                print(f"[*] Markdown 已按标签分类: 移动 {moved} 个文件")

        incremental = args.incremental

        if incremental:
            last_time = get_last_fetch_time(conn, group_id)
            if last_time and last_time.strip():
                print(f"\n[*] 增量模式: 上次同步 {last_time[:16]}")
            else:
                last_time = None
                print(f"\n[*] 增量模式: 首次运行，将全量抓取")
        print(f"[*] 目标: {group_name} (ID: {group_id})")
        if tag_filter:
            print(f"[*] 标签: {' '.join('#' + t for t in tag_filter)}")
        print(f"[*] 开始抓取...")

        end_time = None; page_num = 0; total = 0; skipped = 0
        file_count = 0; latest_time = ""
        seen_tids = set()

        # 指定 --tag 时走标签时间线：拿该标签下最新 20 条，而不是从全组最新 20 里筛
        tag_mode = False
        tag_feeds = []
        if tag_filter:
            menus = fetch_group_menus(page, group_id)
            tag_feeds, missing = resolve_menu_tags(menus, tag_filter)
            for name in missing:
                print(f"[!] 菜单里没有标签 #{name}#，已忽略")
            tag_mode = bool(tag_feeds)
            if tag_mode:
                print(f"[*] 标签时间线: {' / '.join(f'#{n}#' for n, _ in tag_feeds)} (每组最新 20 条)")
            else:
                print("[!] 没有匹配到菜单标签，回退为从最新帖子里筛选")

        def process_batch(topics):
            """处理一批帖子：去重、增量判断、入库、导出、下载附件。"""
            nonlocal total, skipped, file_count, latest_time
            new_topics = []
            stop = False
            for t in topics:
                tid = str(t["topic_id"])
                if tid in seen_tids:
                    continue
                seen_tids.add(tid)
                if topic_exists(conn, tid):
                    skipped += 1
                    continue
                # 增量模式：遇到早于上次记录的就停（保留本批已收集的新帖）
                if incremental and last_time:
                    ct = str(t.get("create_time", ""))
                    if ct and ct < last_time:
                        stop = True
                        break
                new_topics.append(t)

            if not new_topics:
                return 0, stop

            for t in new_topics:
                save_topic(conn, t, group_id, group_name)
                ct = str(t.get("create_time", ""))
                if ct > latest_time:
                    latest_time = ct
            total += len(new_topics)
            conn.commit()
            print(f"{len(new_topics)} 条 (累计 {total}, 跳过 {skipped})")

            # 标签时间线已经是该标签的帖子，无需再按正文标签过滤
            if tag_mode:
                selected = new_topics
            else:
                selected = [t for t in new_topics if topic_matches_tags(t, tag_filter)]
                if tag_filter:
                    print(f"    匹配标签 {len(selected)}/{len(new_topics)} 条")

            # Markdown / JSONL 导出
            if args.format in ("md", "both"):
                save_markdown(selected, group_id, group_name, tag_priority)
            if args.format in ("jsonl", "both"):
                save_jsonl(selected, group_id, group_name)

            # 文件下载（新帖）
            if args.download_files:
                file_count += download_attachments(
                    page, conn, group_id, group_name, selected, fetch_detail=True
                )
            return len(new_topics), stop

        if tag_mode:
            for name, hashtag_id in tag_feeds:
                print(f"  标签 #{name}# ...", end=" ", flush=True)
                topics, _ = fetch_hashtag_topics(page, hashtag_id, 20)
                new_count, _ = process_batch(topics)
                if not new_count:
                    print(f"无新帖 ({skipped}条已跳过), 完成")
                time.sleep(INTERVAL)
        else:
            while True:
                page_num += 1
                if args.max_pages and page_num > args.max_pages: break
                print(f"  第 {page_num} 页 ...", end=" ", flush=True)
                topics, next_et = fetch_topics(page, group_id, end_time)
                if topics is None:
                    print("API 失败"); break

                new_count, stop = process_batch(topics)
                if not new_count:
                    print(f"无新帖 ({skipped}条已跳过), 完成"); break
                if stop:
                    print("  已到增量边界"); break
                if not next_et:
                    print("  已到最后一页"); break
                end_time = next_et
                time.sleep(INTERVAL)

        # 按标签补导出：即使本轮没有新帖，也把库里匹配标签的帖子导出
        if tag_filter:
            matched = []
            for tid, raw in conn.execute(
                "SELECT topic_id, raw_json FROM topics WHERE group_id=?", (str(group_id),)
            ).fetchall():
                try:
                    topic = json.loads(raw)
                except (TypeError, ValueError):
                    continue
                if topic_matches_tags(topic, tag_filter):
                    matched.append(topic)
            if matched:
                print(f"[*] 按标签补导出 {len(matched)} 条...")
                if args.format in ("md", "both"):
                    save_markdown(matched, group_id, group_name, tag_priority)
                if args.format in ("jsonl", "both"):
                    save_jsonl(matched, group_id, group_name)

        # 文件下载（历史帖补漏）：已入库的帖子也要能补下附件
        if args.download_files:
            pending = pending_attachment_topics(conn, group_id)
            if tag_filter:
                pending = [t for t in pending if topic_matches_tags(t, tag_filter)]
            if pending:
                print(f"[*] 补下 {len(pending)} 条历史帖的附件...")
                file_count += download_attachments(page, conn, group_id, group_name, pending)

        # 更新状态：从数据库取最新时间确保准确
        row = conn.execute(
            "SELECT create_time FROM topics WHERE group_id=? ORDER BY create_time DESC LIMIT 1",
            (str(group_id),)
        ).fetchone()
        actual_latest = row[0] if row else ""
        if total > 0 or actual_latest:
            update_fetch_state(conn, group_id, actual_latest or latest_time, total)
        elif skipped > 0:
            update_fetch_state(conn, group_id, "", 0)

        print(f"\n[DONE] 新增 {total} 条, 跳过 {skipped} 条", end="")
        if file_count: print(f", 下载 {file_count} 个文件", end="")
        print(f"\n  数据: {DATA_DIR / sanitize_name(f'{group_id}_{group_name}')}")
        print(f"  数据库: {DB_PATH}")
        browser.close()
        conn.close()


if __name__ == "__main__":
    main()