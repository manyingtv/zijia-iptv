#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
自家直播爬虫 — 公开直播源聚合 + 测速（GitHub Actions 版）

做的事：
  1. 从几个公开大聚合直播列表抓取全部频道（m3u / txt 两种格式都认）
  2. 频道名清洗归一（去高清/4K/频道/直播等噪声词、括号内容、分隔符），
     只保留自家频道模板里的 76 个台（央视 19 + 卫视 35 + 地方 18 + 港澳台 4），
     模板外的台一律丢弃——求精不求多。IPv6 地址剔除，只留 IPv4。
  3. 逐个候选实拉测速：先取播放列表，再拉首个分片测短时吞吐；
     5 秒没响应淘汰、速率低于 1.0 MiB/s 淘汰，每台只留最快的 2 条，
     按 速率→延迟 排序。测速在 Actions 机房做，只能证明源活着且机房侧快，
     家里能不能播、快不快，以电视实测为准（同台留 2 条就是为了换着试）。
  4. 输出 result.m3u（带分组）+ result.txt（TVBox 的 #genre# 分组格式）
     + stats.txt（每台保留/淘汰数、运行时间），由 workflow 提交回仓库。

纯 Python 标准库，Actions 开箱可跑，不用装任何依赖。
速度口径都在下面常量区，要放宽改数字重跑即可。
"""
import ipaddress
import os
import re
import time
import unicodedata
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

# ---------------------------------------------------------------- 源与模板
SOURCES = [
    ("vbskycn", "https://raw.githubusercontent.com/vbskycn/iptv/master/tv/iptv4.m3u"),
    ("YanG-1989", "https://raw.githubusercontent.com/YanG-1989/m3u/main/Gather.m3u"),
    ("iptv-org", "https://iptv-org.github.io/iptv/countries/cn.m3u"),
    ("zbefine", "https://raw.githubusercontent.com/zbefine/iptv/main/iptv.m3u"),
]

# 频道模板：(分组名, [台名...])，顺序就是输出顺序。模板外的台不要。
TEMPLATE = [
    ("📺央视频道", [
        "CCTV-1", "CCTV-2", "CCTV-3", "CCTV-4", "CCTV-5", "CCTV-5+", "CCTV-6",
        "CCTV-7", "CCTV-8", "CCTV-9", "CCTV-10", "CCTV-11", "CCTV-12", "CCTV-13",
        "CCTV-14", "CCTV-15", "CCTV-16", "CCTV-17", "CETV-1",
    ]),
    ("📡卫视频道", [
        "湖南卫视", "浙江卫视", "江苏卫视", "东方卫视", "北京卫视", "广东卫视",
        "深圳卫视", "安徽卫视", "山东卫视", "四川卫视", "河南卫视", "湖北卫视",
        "天津卫视", "重庆卫视", "江西卫视", "东南卫视", "贵州卫视", "广西卫视",
        "云南卫视", "陕西卫视", "辽宁卫视", "吉林卫视", "黑龙江卫视", "内蒙古卫视",
        "宁夏卫视", "青海卫视", "新疆卫视", "西藏卫视", "山西卫视", "河北卫视",
        "福建卫视", "海南卫视", "甘肃卫视", "香港卫视", "大湾区卫视",
    ]),
    ("🏙️地方精选", [
        "广东珠江", "广东新闻", "广东体育", "广州综合", "深圳都市", "北京新闻",
        "上海新闻综合", "江苏新闻", "浙江新闻", "山东新闻", "四川新闻", "湖南都市",
        "湖北综合", "重庆新闻", "天津新闻", "河南新闻", "安徽新闻", "福建新闻综合",
    ]),
    ("🌏港澳台", [
        "凤凰中文", "凤凰资讯", "澳视澳门", "翡翠台",
    ]),
]

# ---------------------------------------------------------------- 测速口径
TIMEOUT = float(os.environ.get("ZIJIA_IPTV_TIMEOUT", "5"))       # 单步请求超时（秒）：慢源直接淘汰
MIN_SPEED = float(os.environ.get("ZIJIA_IPTV_MIN_SPEED", "1.0"))  # 最低速率（MiB/s）：达不到不进结果
KEEP_PER_CHANNEL = 2          # 每台最终只留最快的几条
MAX_CANDIDATES = int(os.environ.get("ZIJIA_IPTV_MAX_CANDIDATES", "10"))  # 每台最多实测几条候选
SEGMENT_DEADLINE = 6          # 测一个分片最多花几秒
TEST_BYTES_CAP = 8 * 1024 * 1024  # 测速最多下载字节数
WORKERS = 24                  # 并发测速线程数（克制，别把源站打挂）
GLOBAL_DEADLINE = 25 * 60     # 全局软上限（秒）：超时就用已测完的结果出文件，不挂死
OUTDIR = os.environ.get("ZIJIA_IPTV_OUTDIR", ".")
MAX_CHANNELS = int(os.environ.get("ZIJIA_IPTV_MAX_CHANNELS", "0"))  # >0 时只测前 N 个台（本地冒烟用）

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) zijia-iptv-crawler"}

# ---------------------------------------------------------------- 名称归一
# 结尾噪声词：反复剥掉（如 湖南卫视高清 → 湖南卫视）
_TAIL_NOISE = [
    "高清", "超清", "标清", "蓝光", "频道", "直播", "综合",
    "1080P", "720P", "576P", "2160P", "FHD", "UHD", "HD", "4K", "8K",
]
# 任意位置的分辨率/编码噪声
_ANY_NOISE = ["1080P", "720P", "2160P", "576P", "4K", "8K", "HEVC", "H265", "H.265"]
# 归一后仍对不上的常见别名 → 模板归一名
_ALIASES = {
    "CCTV4中文国际": "CCTV4",
    "CCTV2财经": "CCTV2",
    "CCTV5+体育": "CCTV5+",
    "CCTV5+体育赛事": "CCTV5+",
    "CCTV9纪录": "CCTV9",
    "CCTV13新闻": "CCTV13",
    "中国教育电视台": "CETV1",
    "中国教育电视台1": "CETV1",
    "凤凰卫视中文台": "凤凰中文",
    "凤凰中文台": "凤凰中文",
    "凤凰卫视资讯台": "凤凰资讯",
    "凤凰资讯台": "凤凰资讯",
    "澳视澳门台": "澳视澳门",
    "广东大湾区卫视": "大湾区卫视",
}


def normalize(name):
    """频道名清洗：模板名和候选名走同一套规则，洗完一致就算对上。"""
    s = unicodedata.normalize("NFKC", name).upper().strip()
    s = re.sub(r"[\[【（(].*?[\]】）)]", "", s)          # 去括号及其中内容
    s = re.sub(r"[\s\-_·•|｜/\\]+", "", s)               # 去分隔符
    s = s.replace("＋", "+")
    for tok in _ANY_NOISE:
        s = s.replace(tok, "")
    changed = True
    while changed:
        changed = False
        for tok in _TAIL_NOISE:
            if len(s) > len(tok) and s.endswith(tok):
                s = s[: -len(tok)]
                changed = True
    return _ALIASES.get(s, s)


# ---------------------------------------------------------------- 抓取解析
def fetch_text(url, timeout=30):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def parse_m3u(text):
    entries = []
    name = None
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("#EXTINF"):
            name = line.rsplit(",", 1)[-1].strip()
            m = re.search(r'tvg-name="([^"]*)"', line)
            if m and m.group(1).strip():
                name = m.group(1).strip()
        elif line and not line.startswith("#"):
            if name:
                entries.append((name, line))
                name = None
    return entries


def parse_txt(text):
    entries = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or line.endswith(",#genre#"):
            continue
        if "," in line:
            n, u = line.split(",", 1)
            if u.strip().startswith("http"):
                entries.append((n.strip(), u.strip()))
    return entries


def parse_list(text):
    return parse_m3u(text) if "#EXTM3U" in text[:200] else parse_txt(text)


def _is_ip(host):
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        return False


def usable_url(url):
    """只留 http(s) 的地址；主机是 IP 字面量时只收 IPv4（域名不解析、无法预判）。"""
    if not url.startswith(("http://", "https://")):
        return False
    host = urllib.parse.urlparse(url).hostname or ""
    if ":" in host:
        return False
    if _is_ip(host):
        return ipaddress.ip_address(host).version == 4
    return True


# ---------------------------------------------------------------- 测速
def _download(url, deadline_s, cap):
    """下载 url，返回 (总字节, 首字节延迟, 耗时)。拉不满 cap 也按实收字节算速率。"""
    req = urllib.request.Request(url, headers=UA)
    t0 = time.monotonic()
    total = 0
    t_first = None
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        while total < cap:
            if time.monotonic() - t0 > deadline_s:
                break
            chunk = r.read(65536)
            if not chunk:
                break
            if t_first is None:
                t_first = time.monotonic()
            total += len(chunk)
    end = time.monotonic()
    ttfb = (t_first - t0) if t_first is not None else (end - t0)
    return total, ttfb, max(end - t0, 0.001)


def _first_segment(playlist_text, base_url):
    """从播放列表里取第一个分片地址；若全是嵌套列表则返回第一个嵌套列表地址。"""
    nested = None
    for line in playlist_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        absu = urllib.parse.urljoin(base_url, line)
        if line.split("?")[0].endswith((".m3u8", ".m3u")):
            if nested is None:
                nested = absu
            continue
        return absu
    return nested


def measure(url, depth=0):
    """实拉一个候选：返回 (速率MiB/s, 延迟s) 或 None（死/慢淘汰）。"""
    try:
        req = urllib.request.Request(url, headers=UA)
        t0 = time.monotonic()
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            head = r.read(65536)
            ttfb = time.monotonic() - t0
            ctype = (r.headers.get("Content-Type") or "").lower()
            is_list = head[:200].decode("utf-8", "ignore").lstrip().startswith("#EXTM3U") \
                or "mpegurl" in ctype or url.split("?")[0].endswith((".m3u8", ".m3u"))
            if is_list:
                body = head
                while len(body) < 512 * 1024:
                    chunk = r.read(65536)
                    if not chunk:
                        break
                    body += chunk
                seg = _first_segment(body.decode("utf-8", "ignore"), url)
                if not seg:
                    return None
                if seg.split("?")[0].endswith((".m3u8", ".m3u")):
                    if depth >= 1:
                        return None
                    return measure(seg, depth + 1)
                total, _t, elapsed = _download(seg, SEGMENT_DEADLINE, TEST_BYTES_CAP)
                if total < 65536:
                    return None
                return total / 1048576.0 / elapsed, ttfb
            # 直连流（flv/ts 等）：就着这条连接继续拉
            total = len(head)
            start = time.monotonic()
            while total < TEST_BYTES_CAP and time.monotonic() - start < SEGMENT_DEADLINE:
                chunk = r.read(65536)
                if not chunk:
                    break
                total += len(chunk)
            elapsed = time.monotonic() - t0
            if total < 65536:
                return None
            return total / 1048576.0 / elapsed, ttfb
    except Exception:
        return None


# ---------------------------------------------------------------- 主流程
def main():
    t_start = time.monotonic()
    # 模板索引：归一名 → (分组, 台名)
    template = []
    index = {}
    for group, names in TEMPLATE:
        for nm in names:
            template.append((group, nm))
            index[normalize(nm)] = (group, nm)
    if MAX_CHANNELS > 0:
        keep_norms = {normalize(nm) for _, nm in template[:MAX_CHANNELS]}
        template = [t for t in template if normalize(t[1]) in keep_norms]
        index = {k: v for k, v in index.items() if k in keep_norms}

    # 1) 抓取 + 匹配
    candidates = {}   # 台名 → [url...]（保序去重）
    src_stats = []
    for src_name, src_url in SOURCES:
        try:
            entries = parse_list(fetch_text(src_url))
        except Exception as e:
            src_stats.append(f"{src_name}: 抓取失败 {e}")
            continue
        matched = 0
        for raw_name, url in entries:
            hit = index.get(normalize(raw_name))
            if not hit or not usable_url(url):
                continue
            lst = candidates.setdefault(hit[1], [])
            if url not in lst:
                lst.append(url)
                matched += 1
        src_stats.append(f"{src_name}: 列表 {len(entries)} 条，模板内新候选 {matched} 条")
        print(src_stats[-1], flush=True)

    # 2) 每台挑候选（主机尽量分散）并汇总待测 URL（同一 URL 只测一次）
    def pick(urls):
        first, rest, seen_hosts = [], [], set()
        for u in urls:
            h = urllib.parse.urlparse(u).hostname
            if h not in seen_hosts:
                seen_hosts.add(h)
                first.append(u)
            else:
                rest.append(u)
        return (first + rest)[:MAX_CANDIDATES]

    jobs = {}         # url → [台名...]
    per_channel = {}  # 台名 → 待测 [url...]
    for _group, nm in template:
        urls = pick(candidates.get(nm, []))
        per_channel[nm] = urls
        for u in urls:
            jobs.setdefault(u, []).append(nm)

    # 3) 并发测速（带全局软上限，超时就用已完成的结果）
    results = {}      # url → (speed, latency)
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(measure, u): u for u in jobs}
        try:
            for fut in as_completed(futs, timeout=GLOBAL_DEADLINE):
                r = fut.result()
                if r is not None:
                    results[futs[fut]] = r
        except TimeoutError:
            print(f"达到全局时限 {GLOBAL_DEADLINE}s，未测完的部分跳过", flush=True)
        for fut in futs:
            fut.cancel()

    # 4) 每台按 速率→延迟 排序，留最快的 KEEP 条
    kept = {}         # 台名 → [(url, speed, latency)...]
    stat_rows = []
    total_found = total_tested = total_kept = 0
    for group, nm in template:
        found = len(candidates.get(nm, []))
        tested_urls = per_channel[nm]
        good = []
        for u in tested_urls:
            if u in results:
                sp, la = results[u]
                if sp >= MIN_SPEED:
                    good.append((u, sp, la))
        good.sort(key=lambda x: (-x[1], x[2]))
        good = good[:KEEP_PER_CHANNEL]
        kept[nm] = good
        total_found += found
        total_tested += len(tested_urls)
        total_kept += len(good)
        stat_rows.append(
            f"{nm}: 候选 {found}，实测 {len(tested_urls)}，保留 {len(good)}，淘汰 {len(tested_urls) - len(good)}"
        )
        print(stat_rows[-1], flush=True)

    # 5) 输出
    os.makedirs(OUTDIR, exist_ok=True)
    m3u_lines = ["#EXTM3U"]
    txt_lines = []
    for group, names in TEMPLATE:
        block = [(nm, kept.get(nm, [])) for nm in names if kept.get(nm)]
        if not block:
            continue
        txt_lines.append(f"{group},#genre#")
        for nm, urls in block:
            for u, _sp, _la in urls:
                m3u_lines.append(f'#EXTINF:-1 group-title="{group}",{nm}')
                m3u_lines.append(u)
                txt_lines.append(f"{nm},{u}")
        txt_lines.append("")
    with open(os.path.join(OUTDIR, "result.m3u"), "w", encoding="utf-8") as f:
        f.write("\n".join(m3u_lines) + "\n")
    with open(os.path.join(OUTDIR, "result.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(txt_lines))

    elapsed = time.monotonic() - t_start
    stats = [
        "自家直播爬虫运行统计",
        f"运行时间: {elapsed:.0f} 秒",
        f"测速口径: 超时 {TIMEOUT:g} 秒 / 最低速率 {MIN_SPEED:g} MiB/s / 每台留 {KEEP_PER_CHANNEL} 条 / 每台最多测 {MAX_CANDIDATES} 条",
        "",
        "== 抓取源 ==",
        *src_stats,
        "",
        f"== 汇总 ==\n模板台数 {len(template)}，候选合计 {total_found}，实测 {total_tested}，最终保留 {total_kept} 条（{sum(1 for v in kept.values() if v)} 个台有可用源）",
        "",
        "== 每台明细 ==",
        *stat_rows,
    ]
    with open(os.path.join(OUTDIR, "stats.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(stats) + "\n")
    print(stats[7], flush=True)
    print(f"完成，用时 {elapsed:.0f} 秒", flush=True)


if __name__ == "__main__":
    main()
