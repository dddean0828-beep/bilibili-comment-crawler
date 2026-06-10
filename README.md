# Bilibili Comment Crawler

基于 Python asyncio 的 B 站评论异步爬虫，支持自动获取首页热门视频并并发抓取最热/最新评论。

## 技术栈

- **asyncio + aiohttp**：全异步网络请求，Semaphore 控制并发数量
- **Playwright**：模拟浏览器登录，自动保存与复用 Cookie
- **asyncio.Queue**：生产者-消费者流水线架构，Producer / FetchWorker / StorageWorker 三层解耦
- **SQLite + CSV**：双格式数据落地，aiosqlite 异步写入

## 架构
Producer（发现热门视频）
↓ asyncio.Queue
FetchWorker × N（并发抓取评论）
↓ asyncio.Queue
StorageWorker（批量写入 SQLite + CSV）

## 功能

- 自动抓取 B 站个人首页播放量最高的 Top 3 视频
- 分别抓取每个视频的最热评论与最新评论
- Cookie 持久化，避免重复登录
- 并发数、抓取数量均可配置

## 运行方法

**安装依赖**
```bash
pip install aiohttp playwright aiosqlite
playwright install chromium
```

**运行**
```bash
python bilibili_crawler_v6.py
```

首次运行会打开浏览器，手动扫码登录后 Cookie 自动保存，后续运行无需重复登录。

## 注意

本项目仅供学习交流，请遵守 B 站用户协议及相关法律法规。
