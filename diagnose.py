# 单独运行这个文件，看评论请求的真实 URL
# 保存为 diagnose.py，和主文件放同一目录

import asyncio
from playwright.async_api import async_playwright
import json

COOKIE_FILE = "../data/bilibili_cookies.json"  # 改成你的路径
TEST_BVID   = "BV1U1Lv6pEBN"                  # 改成任意一个 bvid

async def main():
    cookies = json.load(open(COOKIE_FILE))

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True, slow_mo=300)
        ctx     = await browser.new_context(viewport={"width": 1280, "height": 800})
        await ctx.add_cookies(cookies)

        page = await ctx.new_page()

        # 监听所有请求，打印包含 "reply" 的 URL
        page.on("request",  lambda r: print(f"[REQ]  {r.url}") if "reply" in r.url else None)
        page.on("response", lambda r: print(f"[RESP] {r.url}") if "reply" in r.url else None)

        await page.goto(f"https://www.bilibili.com/video/{TEST_BVID}",
                        wait_until="domcontentloaded")
        await page.wait_for_timeout(2000)

        # 滚动触发评论加载
        for pct in [0.3, 0.6, 0.85]:
            await page.evaluate(f"window.scrollTo(0, document.body.scrollHeight * {pct})")
            await page.wait_for_timeout(800)

        await page.wait_for_timeout(3000)  # 多等几秒，确保请求都打印出来

        # 替换掉上面那段 html_snippet 代码，改成这个

        # 检查1：看页面里有没有 iframe
        iframes = await page.evaluate("""
                () => {
                    const frames = document.querySelectorAll('iframe');
                    return Array.from(frames).map(f => ({
                        src: f.src,
                        id: f.id,
                        className: f.className
                    }));
                }
            """)
        print(f"\n[iframe列表] {iframes}\n")

        # 检查2：直接截图，看评论区是否真的可见
        await page.screenshot(path="debug_screenshot.png", full_page=False)
        print("[截图] 已保存为 debug_screenshot.png，请打开看评论区是否在屏幕上")

        # 检查3：打印当前视口内所有有 class 的元素的 class 名
        all_classes = await page.evaluate("""
                () => {
                    const els = document.querySelectorAll('[class]');
                    const classes = new Set();
                    els.forEach(el => {
                        // 用 getAttribute 代替 el.className，避免 SVG 元素报错
                        const cls = el.getAttribute('class') || '';
                        cls.split(' ').forEach(c => {
                            if (c.includes('comment') || c.includes('reply') || c.includes('nav')) {
                                classes.add(c);
                            }
                        });
                    });
                    return [...classes];
                }
            """)
        print(f"\n[相关class名] {all_classes}\n")

        shadow_info = await page.evaluate("""
                () => {
                    const results = [];
                    // 遍历所有元素，找有 shadowRoot 的
                    document.querySelectorAll('*').forEach(el => {
                        if (el.shadowRoot) {
                            results.push({
                                tag: el.tagName,
                                id: el.id,
                                class: el.getAttribute('class') || ''
                            });
                        }
                    });
                    return results;
                }
            """)
        print(f"\n[Shadow DOM 宿主] {shadow_info}\n")

        shadow_html = await page.evaluate("""
                () => {
                    const host = document.querySelector('bili-comments');
                    if (!host || !host.shadowRoot) return '未找到 bili-comments 或其 shadowRoot';
                    // 取前1000字符，找排序 tab 的结构
                    return host.shadowRoot.innerHTML.slice(0, 1000);
                }
            """)
        print(f"\n[Shadow HTML]\n{shadow_html}\n")

        await browser.close()



asyncio.run(main())