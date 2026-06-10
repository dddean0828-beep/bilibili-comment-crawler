"""
B站评论爬虫 v6（Queue流水线版）
=====================================================
相比 v5 的改动：

✅ 引入 asyncio.Queue
✅ Producer -> Fetch Worker -> Storage Worker
✅ 边抓边存
✅ 去掉 _fetch_all_concurrent()
✅ 单独存储线程，避免文件并发写入
一句话总结：Producer负责生产视频任务，Fetch Worker负责消费视频任务并生产评论数据，
        Storage Worker负责消费评论数据并保存到磁盘，
        而两个 Queue 就像两个中转站，把三个工作环节连接成一条高效流水线。
"""

import asyncio
import os
import csv
import json
import re
import sqlite3
import ssl
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field

import aiohttp
from playwright.async_api import async_playwright, BrowserContext, Page
from pathlib import Path
from datetime import datetime

# ══════════════════════════════════════════════════════════
# 常量配置
# ══════════════════════════════════════════════════════════

COOKIE_FILE = "../data/my_claude_bili_cookies.json"
DB_FILE = "my_claude_bili_comments_v6.db"
CSV_FILE = "my_claude_bili_comments_v6.csv"
LOGIN_TIMEOUT = 120
HOME_URL = "https://www.bilibili.com"
COMMENT_API = "https://api.bilibili.com/x/v2/reply/main"
VIDEO_INFO_API = "https://api.bilibili.com/x/web-interface/view?bvid={bvid}"
NAV_INFO_API = "https://api.bilibili.com/x/web-interface/nav"

# ✅ 改动：新增常量，控制自动获取前几名
TOP_VIDEO_COUNT = 3

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)

# ── SSL 证书（macOS 兼容）──────────────────────────────
try:
    import certifi
    _SSL_CTX = ssl.create_default_context(cafile=certifi.where())
except ImportError:
    _SSL_CTX = ssl.create_default_context()
    _SSL_CTX.check_hostname = False
    _SSL_CTX.verify_mode = ssl.CERT_NONE

# ══════════════════════════════════════════════════════════
# 数据模型
# ══════════════════════════════════════════════════════════

@dataclass
class Comment:
    video_bvid: str
    video_title: str
    sort_type: str
    rank: int
    username: str
    content: str
    likes: int
    publish_time: str
    reply_count: int
    crawled_at: str = field(
        default_factory=lambda: datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    )


# ══════════════════════════════════════════════════════════
# Cookie 管理器（不变）
# ══════════════════════════════════════════════════════════

class CookieManager:
    def __init__(self, path: str = COOKIE_FILE):
        self.path = Path(path)

    def exists(self) -> bool:
        return self.path.exists()

    def save(self, cookies: list[dict]):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump(cookies, f, ensure_ascii=False, indent=2)
        print(f"[Cookie] 已保存 {len(cookies)} 个 Cookie -> {self.path}")

    def load(self) -> list[dict]:
        with open(self.path, encoding="utf-8") as f:
            cookies = json.load(f)
        print(f"[Cookie] 已加载 {len(cookies)} 个 Cookie <- {self.path}")
        return cookies

    def delete(self):
        if self.path.exists():
            self.path.unlink()
            print("[Cookie] 已删除过期 Cookie 文件")

    def to_header_string(self, cookies: list[dict]) -> str:
        return "; ".join(f"{c['name']}={c['value']}" for c in cookies)

    def to_aiohttp_dict(self, cookies: list[dict]) -> dict:
        """
        ✅ 新增：把 Cookie 列表转成 {name: value} 字典。
        aiohttp 的 session.get(cookies=...) 接受这个格式。
        """
        return {c["name"]: c["value"] for c in cookies}


# ══════════════════════════════════════════════════════════
# 数据库（不变）
# ══════════════════════════════════════════════════════════

class Database:
    def __init__(self, path: str = DB_FILE):
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS comments(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                video_bvid TEXT,
                video_title TEXT,
                sort_type TEXT,
                rank INTEGER,
                username TEXT,
                content TEXT,
                likes INTEGER,
                publish_time TEXT,
                reply_count INTEGER,
                crawled_at TEXT
            )
        """)
        self.conn.commit()
        print(f"[DB] 已连接：{path}")

    def save(self, comments: list[Comment]):
        rows = [
            (c.video_bvid, c.video_title, c.sort_type, c.rank,
             c.username, c.content, c.likes, c.publish_time,
             c.reply_count, c.crawled_at)
            for c in comments
        ]
        self.conn.executemany("""
            INSERT INTO comments
                (video_bvid, video_title, sort_type, rank, username,
                 content, likes, publish_time, reply_count, crawled_at)
            VALUES (?,?,?,?,?,?,?,?,?,?)
        """, rows)
        self.conn.commit()
        print(f"[DB] 已写入 {len(rows)} 条")

    def close(self):
        self.conn.close()


# ══════════════════════════════════════════════════════════
# CSV（不变）
# ══════════════════════════════════════════════════════════

FIELDS = ["video_bvid", "video_title", "sort_type", "rank",
          "username", "content", "likes", "publish_time",
          "reply_count", "crawled_at"]


class CSVWriter:
    def __init__(self, path: str = CSV_FILE):
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        if not Path(path).exists():
            with open(path, "w", newline="", encoding="utf-8-sig") as f:
                csv.DictWriter(f, fieldnames=FIELDS).writeheader()
        print(f"[CSV] 已准备：{path}")

    def save(self, comments: list[Comment]):
        with open(self.path, "a", newline="", encoding="utf-8-sig") as f:
            w = csv.DictWriter(f, fieldnames=FIELDS)
            for c in comments:
                w.writerow(vars(c))
        print(f"[CSV] 已写入 {len(comments)} 条")


# ══════════════════════════════════════════════════════════
# 核心爬虫
# ══════════════════════════════════════════════════════════

class BilibiliCrawler:
    def __init__(self, headless: bool = True, slow_mo: int = 600):
        self.headless = headless
        self.slow_mo = slow_mo
        self.cookie_mgr = CookieManager()
        self.db = Database()
        self.csv = CSVWriter()
        self._cookies: list[dict] = []
        self.semaphore = asyncio.Semaphore(2)   # 同时最多2个并发（v4是3，稍微保守一点）

        # ✅ 改动：aiohttp session 在 run() 里统一创建后传进来
        # 这里先声明为 None，run() 里赋值
        self._session: aiohttp.ClientSession | None = None

        # ════════════════════════════════
        # ✅ Queue 流水线新增
        # ════════════════════════════════
        # 抓取 worker 的数量
        self.NUM_WORKERS = 2

        # 待抓取视频队列
        self.bvid_queue = asyncio.Queue(maxsize=5)

        # 待保存评论队列
        self.result_queue = asyncio.Queue(maxsize=100)

    # ══════════════════════════════════════════════════════
    # 一、浏览器启动
    # ══════════════════════════════════════════════════════

    async def _launch(self, playwright) -> tuple:
        browser = await playwright.chromium.launch(
            headless=self.headless,
            slow_mo=self.slow_mo,
            args=["--disable-blink-features=AutomationControlled"],
        )
        ctx = await browser.new_context(
            user_agent=USER_AGENT,
            viewport={"width": 1440, "height": 900},
            locale="zh-CN"
        )
        await ctx.add_init_script(
            "Object.defineProperty(navigator,'webdriver',{get:()=>undefined})"
        )
        return browser, ctx

    # ══════════════════════════════════════════════════════
    # ✅ 新增工具方法：route 拦截注册
    # 放到单独一个方法里，登录页和首页都能复用
    # ══════════════════════════════════════════════════════

    async def _setup_route_intercept(self, page: Page):
        """
        注册资源拦截规则：
        - 丢弃：image / font / media / stylesheet（加载慢、对爬虫无用）
        - 放行：document / xhr / fetch / script（页面结构和 API 请求必须保留）

        ⚠️ 必须在 page.goto() 之前调用，否则页面加载时的请求已经发出，拦不到。
        ⚠️ 绝对不能 abort xhr / fetch，否则评论 API 被误杀，数据拿不到。
        """
        BLOCKED_TYPES = {"image", "font", "media", "stylesheet"}

        async def handle_route(route):
            if route.request.resource_type in BLOCKED_TYPES:
                await route.abort()
            else:
                await route.continue_()

        await page.route("**/*", handle_route)
        print(f"  [Route] 拦截已注册（过滤：{', '.join(BLOCKED_TYPES)}）")

    # ══════════════════════════════════════════════════════
    # 二、登录流程
    # ══════════════════════════════════════════════════════

    async def _login(self, ctx: BrowserContext) -> list[dict]:
        print("\n" + "═" * 55)
        print("  🔐 未检测到有效登录状态，开始登录流程")
        print("═" * 55)

        page = await ctx.new_page()

        # ✅ 改动：登录页也加 route 拦截，减少无用资源加载
        await self._setup_route_intercept(page)

        await page.goto(HOME_URL, wait_until="domcontentloaded", timeout=30000)
        await page.wait_for_timeout(2000)

        login_btn_selector = [".header-login-entry"]
        clicked = False
        for sel in login_btn_selector:
            try:
                btn = await page.wait_for_selector(sel, timeout=3000)
                if btn and await btn.is_visible():
                    await btn.click()
                    clicked = True
                    print(f"  已点击登录按钮")
                    break
            except Exception:
                continue

        if not clicked:
            print("  未找到登录按钮，直接导航到登录页...")
            await page.goto("https://passport.bilibili.com/login", wait_until="domcontentloaded")

        await page.wait_for_timeout(1500)

        print(f"\n  👉 请在浏览器窗口中完成登录（扫码或账号密码）")
        print(f"  ⏳ 等待登录完成，最长等待 {LOGIN_TIMEOUT} 秒...\n")

        login_success = await self._wait_for_login(page)

        if not login_success:
            raise TimeoutError(f"超过 {LOGIN_TIMEOUT} 秒未检测到登录成功，请重试")

        print("  ✅ 登录成功！正在提取 Cookie...")
        await page.wait_for_timeout(2000)

        cookies = await ctx.cookies("https://www.bilibili.com")
        await page.close()
        return cookies

    async def _wait_for_login(self, page: Page) -> bool:
        deadline = time.time() + LOGIN_TIMEOUT
        while time.time() < deadline:
            await page.wait_for_timeout(2000)
            try:
                current_url = page.url
                if "bilibili.com" in current_url and "passport" not in current_url:
                    logged_in = await page.evaluate("""
                        () => {
                            const indicators = [
                                '.header-avatar-wrap',
                                '.bili-avatar',
                                '[class*=avatar]',
                                '.user-con .name',
                            ];
                            return indicators.some(sel => {
                                const el = document.querySelector(sel);
                                return el && el.offsetParent !== null;
                            });
                        }
                    """)
                    if logged_in:
                        return True

                cookies = await page.context.cookies("https://www.bilibili.com")
                if any(c["name"] == "SESSDATA" for c in cookies):
                    return True
            except Exception:
                pass

        return False

    # ══════════════════════════════════════════════════════
    # 三、登录态验证（同步，不变）
    # ══════════════════════════════════════════════════════

    def _verify_login(self, cookies: list[dict]) -> tuple[bool, str]:
        print("\n[验证] 正在验证 Cookie 有效性...")
        try:
            cookie_str = self.cookie_mgr.to_header_string(cookies)
            req = urllib.request.Request(NAV_INFO_API)
            req.add_header("User-Agent", USER_AGENT)
            req.add_header("Referer", HOME_URL + "/")
            req.add_header("Cookie", cookie_str)

            with urllib.request.urlopen(req, timeout=10, context=_SSL_CTX) as resp:
                data = json.loads(resp.read().decode("utf-8"))

            nav_data = data.get("data", {})
            is_login = nav_data.get("isLogin", False)
            uname = nav_data.get("uname", "")
            return is_login, uname

        except Exception as e:
            print(f"[验证] 请求失败：{e}")
            return False, ""

    # ══════════════════════════════════════════════════════
    # 四、首页抓取播放量前 N 的视频
    # ✅ 改动：原来只返回单个 bvid，现在返回前 TOP_VIDEO_COUNT 个
    # ══════════════════════════════════════════════════════

    async def _get_top_video_bvids(self, ctx: BrowserContext) -> list[str]:
        """
        用已注入 Cookie 的浏览器访问首页，
        扫描所有视频卡片，按播放量降序排列，返回前 TOP_VIDEO_COUNT 个 bvid。

        ✅ 改动说明：
        - 原方法名 _get_top_video_bvid（单数），改为 _get_top_video_bvids（复数）
        - 原来用 max() 取最大值，现在用 sorted() 排序后切片
        - 返回类型从 str 改为 list[str]
        """
        print(f"\n[1/3] 打开已登录的 B站首页，寻找播放量前 {TOP_VIDEO_COUNT} 的视频...")
        page = await ctx.new_page()

        # ✅ 改动：首页也加 route 拦截
        await self._setup_route_intercept(page)

        await page.goto(HOME_URL, wait_until="domcontentloaded", timeout=30000)

        card_data = await page.evaluate("""
            () => {
                const results = [];
                const links = document.querySelectorAll(
                    '.bili-video-card__wrap a[href*="/video/BV"]'
                );
                links.forEach(a => {
                    const card = a.closest('.bili-video-card__wrap');
                    if (!card) return;
                    const statEl = card.querySelector(
                        '.bili-video-card__stats--item span:last-child'
                    );
                    if (!statEl) return;
                    results.push({
                        href: a.href,
                        viewText: statEl.innerText.trim()
                    });
                });
                return results;
            }
        """)

        await page.close()

        if not card_data:
            raise RuntimeError("首页未找到视频卡片，请检查网络")

        print(f"  找到 {len(card_data)} 个视频卡片")

        # 先按 bvid 去重，同一个 bvid 只保留播放量最高的一条
        seen = {}
        for card in card_data:
            m = re.search(r"(BV\w+)", card["href"])
            if not m:
                continue
            bvid = m.group(1)
            if bvid not in seen or self._parse_views(card["viewText"]) > self._parse_views(seen[bvid]["viewText"]):
                seen[bvid] = card

        # 再排序取前 N
        sorted_cards = sorted(
            seen.values(),
            key=lambda d: self._parse_views(d["viewText"]),
            reverse=True
        )
        top_cards = sorted_cards[:TOP_VIDEO_COUNT]

        # 提取 bvid，跳过无法解析的
        bvid_list = []
        for card in top_cards:
            m = re.search(r"(BV\w+)", card["href"])
            if m:
                bvid = m.group(1)
                bvid_list.append(bvid)
                print(f"  ▶ 播放量：{card['viewText']:>8}  bvid：{bvid}  {card['href']}")
            else:
                print(f"  ⚠️  无法提取 bvid：{card['href']}")

        if not bvid_list:
            raise RuntimeError("未能提取到任何有效 bvid")

        print(f"  ✅ 共提取 {len(bvid_list)} 个 bvid")
        return bvid_list

    # ══════════════════════════════════════════════════════
    # 新增Queue：生产者Producer
    # ══════════════════════════════════════════════════════

    async def _producer(self, bvid_list: list[str]):
        print("\n 【Producer】开始生产任务")

        for bvid in bvid_list:
            await self.bvid_queue.put(bvid)
            print(f"【Producer】已加入队列：{bvid}")

        # 放入结束哨兵，告诉 worker 工作结束了
        # 需要循环 NUM_WORKERS 次是因为有两个工人，需要分别告知
        for _ in range(self.NUM_WORKERS):
            await self.bvid_queue.put(None)

        print("[Producer] 全部任务已放入队列")


    # ══════════════════════════════════════════════════════
    # 五、✅ 改动：aiohttp 异步请求（替换 urllib + run_in_executor）
    # ══════════════════════════════════════════════════════

    async def _aiohttp_get(self, url: str) -> dict:
        """
        真正的异步 HTTP GET，直接 await，不需要 run_in_executor 绕弯子。

        ✅ 改动说明：
        - 原来：urllib（同步）→ run_in_executor → 假装异步
        - 现在：aiohttp（原生异步）→ 直接 await
        - session 在 run() 里统一创建，这里复用，避免每次请求都新建连接
        - cookies 用 to_aiohttp_dict() 转成字典格式传入
        """
        headers = {
            "User-Agent": USER_AGENT,
            "Referer": HOME_URL + "/",
        }
        cookie_dict = self.cookie_mgr.to_aiohttp_dict(self._cookies)

        async with self._session.get(url, headers=headers, cookies=cookie_dict) as resp:
            return await resp.json(content_type=None)  # content_type=None 避免 json 解析报错

    # ══════════════════════════════════════════════════════
    # Queue：评论抓取 Worker
    # ══════════════════════════════════════════════════════
    async def _fetch_worker(self, work_id: int):
        while True:
            bvid = await self.bvid_queue.get()
            # 收到结束信号
            if bvid is None:
                self.bvid_queue.task_done()
                print(f"[Worker-{work_id}] 收到哨兵，退出")
                break

            print(f"[Worker-{work_id} 开始抓取：{bvid}]")

            try:
                comments = await self._fetch_one_video(bvid)
                for comment in comments:
                    await self.result_queue.put(comment)
            except Exception as e:
                print(f"[Worker]-{work_id} 抓取失败：{bvid}")
                print(e)
            finally:
                self.bvid_queue.task_done()


    # ══════════════════════════════════════════════════════
    # 六、单视频异步抓取（改用 _aiohttp_get）
    # ══════════════════════════════════════════════════════

    async def _fetch_one_video(self, bvid: str) -> list[Comment]:
        """
        抓取单个视频的最热+最新评论。

        ✅ 改动：_async_api_get → _aiohttp_get
        其余逻辑（semaphore、延迟、评论解析）不变。
        """
        async with self.semaphore:
            print(f"\n[并发] 开始抓取 {bvid}")
            await asyncio.sleep(0.8)

            # 获取视频信息（aid + title）
            data = await self._aiohttp_get(VIDEO_INFO_API.format(bvid=bvid))

            if data.get("code") != 0:
                raise RuntimeError(f"视频信息接口错误：{data.get('message')}")

            aid = data["data"]["aid"]
            title = data["data"]["title"]
            print(f"  标题：{title[:40]}")

            all_comments = []
            for mode, label in [(2, "最热"), (1, "最新")]:
                await asyncio.sleep(1.5)

                params = urllib.parse.urlencode({
                    "type": 1,
                    "oid": aid,
                    "mode": mode,
                    "ps": 10,
                    "pn": 1,
                })
                resp_data = await self._aiohttp_get(f"{COMMENT_API}?{params}")

                if resp_data.get("code") != 0:
                    print(f"  ⚠️ {bvid} 「{label}」评论接口错误：{resp_data.get('message')}")
                    continue

                replies = resp_data.get("data", {}).get("replies") or []
                print(f"  [{label}] 返回 {len(replies)} 条评论")

                for rank, r in enumerate(replies[:10], start=1):
                    ts = r.get("ctime", 0)
                    pub = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
                    comment = Comment(
                        video_bvid=bvid,
                        video_title=title,
                        sort_type=label,
                        rank=rank,
                        username=r.get("member", {}).get("uname", ""),
                        content=r.get("content", {}).get("message", ""),
                        likes=r.get("like", 0),
                        publish_time=pub,
                        reply_count=r.get("rcount", 0),
                    )
                    print(f"    [{rank:02d}] {comment.username}（👍{comment.likes}）：{comment.content[:40]}")
                    all_comments.append(comment)

            print(f"[并发] ✓ {bvid} 完成，共 {len(all_comments)} 条")
            return all_comments


    # ══════════════════════════════════════════════════════
    # Queue：存储 Worker
    # ══════════════════════════════════════════════════════
    async def _storage_worker(self):
        print("\n[Storage] 存储线程启动...")
        BATCH_SIZE = 20
        buffer = []
        total = 0
        while True:
            item = await self.result_queue.get()    # 从评论队列取出评论保存
            # 结束信号
            if item is None:
                # 20条一个批次，但是如果剩下不足20条不构成一个批次，一次性保存
                if buffer:
                    self.csv.save(buffer)
                    self.db.save(buffer)
                    total += len(buffer)
                    buffer.clear()
                self.result_queue.task_done()
                break
            buffer.append(item)
            self.result_queue.task_done()
            if len(buffer) >= BATCH_SIZE:
                self.csv.save(buffer)
                self.db.save(buffer)
                total += len(buffer)
                print(f"[Storage] 已保存 {total} 条")
                buffer.clear()
        print(f"[Storage] 全部完成，共保存 {total} 条")


    # ══════════════════════════════════════════════════════
    # 七、主流程
    # ✅ 改动：
    #   1. _get_top_video_bvid → _get_top_video_bvids（返回列表）
    #   2. 去掉硬编码 bvid_list
    #   3. aiohttp session 在这里统一创建和关闭
    # ══════════════════════════════════════════════════════

    async def run(self):
        async with async_playwright() as pw:
            browser, ctx = await self._launch(pw)

            # ── Cookie 判断（不变）────────────────────────
            if self.cookie_mgr.exists():
                saved_cookies = self.cookie_mgr.load()
                is_valid, uname = self._verify_login(saved_cookies)

                if is_valid:
                    print(f"[验证] ✅ Cookie 有效，当前用户：{uname}（免登录）")
                    await ctx.add_cookies(saved_cookies)
                    self._cookies = saved_cookies
                else:
                    print("[验证] ❌ Cookie 已过期，需要重新登录")
                    self.cookie_mgr.delete()
                    new_cookies = await self._login(ctx)
                    self.cookie_mgr.save(new_cookies)
                    await ctx.add_cookies(new_cookies)
                    self._cookies = new_cookies
            else:
                print("[Cookie] 未找到本地 Cookie，首次开始登录...")
                new_cookies = await self._login(ctx)
                self.cookie_mgr.save(new_cookies)
                await ctx.add_cookies(new_cookies)
                self._cookies = new_cookies

            # ✅ 改动：调用新方法，直接得到列表
            bvid_list = await self._get_top_video_bvids(ctx)
            await browser.close()

        # ✅ 改动：在这里统一创建 aiohttp session，用完再关闭
        # 用 async with 保证无论是否出错，session 都会被正确关闭
        # connector=aiohttp.TCPConnector(ssl=False) 跳过 SSL 验证（macOS 可能需要）
        async with aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=False)
        ) as session:
            self._session = session

            # ===========================
            # 启动存储线程
            # ===========================
            storage_task = asyncio.create_task(self._storage_worker(), name="bilibili_crawler_v6")

            # ===========================
            # 启动生产者
            # ===========================
            producer_task = asyncio.create_task(
                self._producer(bvid_list), name="bilibili_crawler_v6"
            )

            # ===========================
            # 启动抓取 worker
            # ===========================
            worker_task = [
                asyncio.create_task(self._fetch_worker(i+1))
                for i in range(self.NUM_WORKERS)
            ]

            # 等待生产完成 -> 所有BV都放进队列了
            await producer_task

            # 等待所有视频任务完成 -> 所有 put 进去的数据，都对应一个 task_done
            await self.bvid_queue.join()

            # 等所有 worker 真正退出
            await asyncio.gather(*worker_task)

            # 通知存储线程退出
            await self.result_queue.put(None)

            # 等待存储线程结束 -> 把最后剩余数据保存
            await storage_task

        # ────────────────────────────────
        # 收尾
        # ────────────────────────────────
        self.db.close()
        print()
        print("═" * 55)
        print("  ✅ 全部完成！")
        print(f"  CSV → {os.path.abspath(self.csv.path)}")
        print(f"  DB  → {os.path.abspath(self.db.path)}")
        print("═" * 55)

    # ══════════════════════════════════════════════════════
    # 工具（不变）
    # ══════════════════════════════════════════════════════

    @staticmethod
    def _parse_views(text: str) -> int:
        text = text.strip().replace(",", "")
        try:
            if "亿" in text:
                return int(float(text.replace("亿", "")) * 1_0000_0000)
            elif "万" in text:
                return int(float(text.replace("万", "")) * 10000)
            else:
                return int(re.sub(r"[^\d]", "", text) or 0)
        except (ValueError, TypeError):
            return 0


# ══════════════════════════════════════════════════════════
# 入口
# ══════════════════════════════════════════════════════════

if __name__ == '__main__':
    print("B站评论爬虫 v6")
    print(f"Cookie 文件：{COOKIE_FILE}")
    print(f"数据库文件：{DB_FILE}")
    print(f"CSV  文件：{CSV_FILE}\n")

    crawler = BilibiliCrawler(
        headless=False,
        slow_mo=600,
    )
    asyncio.run(crawler.run())