#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
自家直播爬虫 — 公开直播源聚合 + 测速 + 真直播校验（GitHub Actions 版）

做的事：
  1. 从公开大聚合直播列表抓取全部频道（m3u / txt 两种格式都认），
     频道名清洗归一（去高清/4K/频道/直播等噪声词、括号内容、分隔符，
     含港澳台英文台名、浙江全套各种叫法的别名对表），只保留自家
     频道模板里的 179 个台（央视 19 + 卫视 35 + 地方精选 18 + 浙江
     全套 8 + 港澳台 4 + 台湾 14 + 浙江地方 74），模板外的台一律丢弃
     ——求精不求多。IPv6 地址剔除，只留 IPv4。
  2. 逐个候选实拉测速：先取播放列表，再拉首个分片测短时吞吐；
     超时没响应、拉不到数据（真死）才淘汰；速率只用来排序、不当
     淘汰门槛——海外机房测国内/港澳台源普遍偏慢，v2 卡 0.5 MiB/s
     一关刷掉 540/577 条，CCTV 与港澳台几乎全灭，纯属误杀。
     另修两个 v2 的解析毛病：跳转源按跳转后的最终地址拼相对分片
     （短链源此前拼错主机被误判死）；主列表的子列表按 EXT-X-
     STREAM-INF 标记认（子地址不带 .m3u8 后缀时此前被当分片误判）。
  3. 过了测速再过两道“真直播”校验（验收标准：名单里每条都要真出画面）：
     ① 假图校验——隔开取两个分片比对内容，若字节完全相同（静态图
        轮播的特征）判假淘汰；② 列表推进校验——隔几秒重拉播放列表，
        媒体序列号和分片表纹丝不动判假淘汰；回的是 mp4 文件、直连带
        超大文件长度（录播文件冒充直播）、列表带结束标记（录播/点播）
        同样判假。两道都只凭实锤淘汰：取不到第二片、重拉失败等拿不到
        证据的情况一律放行，宁可放过、不可误杀。
  4. 每台按 速率→延迟 排序留最快的 3 条，输出 result.m3u（带分组）
     + result.txt（TVBox 的 #genre# 分组格式）+ stats.txt（每台的保留数
     与三种淘汰原因分开计数），由 workflow 提交回仓库。
     测速在 Actions 机房做，只能证明源活着、机房侧快且内容是真直播；
     家里播着快不快，以电视实测为准（每台留 3 条就是为了换着试）。

纯 Python 标准库，Actions 开箱可跑，不用装任何依赖。
速度口径都在下面常量区，要放宽改数字重跑即可。
"""
import base64
import gzip
import ipaddress
import json
import os
import re
import time
import unicodedata
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

# ---------------------------------------------------------------- 源与模板
# 源表全部实拉验过（条数/模板内候选数见交付说明）；给的是别人现成的大列表，
# 本爬虫只做聚合+校验，不依赖任何一家的配置通道。
SOURCES = [
    ("Guovin", "https://raw.githubusercontent.com/Guovin/iptv-api/gd/output/result.m3u"),
    ("suxuang", "https://raw.githubusercontent.com/suxuang/myIPTV/main/ipv4.m3u"),
    ("zbefine", "https://raw.githubusercontent.com/zbefine/iptv/main/iptv.m3u"),
    ("beijing-unicom", "https://raw.githubusercontent.com/qwerttvv/Beijing-IPTV/master/IPTV-Unicom.m3u"),
    ("vbskycn", "https://raw.githubusercontent.com/vbskycn/iptv/master/tv/iptv4.m3u"),
    ("vbskycn-txt", "https://raw.githubusercontent.com/vbskycn/iptv/master/tv/iptv4.txt"),
    ("iptv-org-cn", "https://iptv-org.github.io/iptv/countries/cn.m3u"),
    ("iptv-org-hk", "https://iptv-org.github.io/iptv/countries/hk.m3u"),
    ("iptv-org-mo", "https://iptv-org.github.io/iptv/countries/mo.m3u"),
    ("iptv-org-tw", "https://iptv-org.github.io/iptv/countries/tw.m3u"),
    ("YanG-1989", "https://raw.githubusercontent.com/YanG-1989/m3u/main/Gather.m3u"),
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
    ("🏠浙江全套", [
        "浙江经济生活", "浙江钱江都市", "浙江教育科技", "浙江民生休闲",
        "浙江公共新闻", "之江纪录", "浙江国际", "浙江少儿",
    ]),
    ("🌏港澳台", [
        "凤凰中文", "凤凰资讯", "澳视澳门", "翡翠台",
    ]),
    ("🏝️台湾", [
        "台视", "台视新闻", "中视", "华视", "民视", "公视",
        "TVBS亚洲", "TVBS新闻", "中天新闻", "东森新闻", "东森超视",
        "三立新闻", "年代新闻", "客家电视",
    ]),
    ("🏯浙江地方", [
        "杭州综合", "杭州明珠", "杭州生活", "杭州影视", "杭州少儿",
        "宁波新闻综合", "宁波-2", "宁波-3", "宁波-4",
        "温州新闻综合", "温州经济科教", "温州都市生活", "温州公共",
        "嘉兴新闻综合", "湖州新闻综合", "湖州公共", "湖州文化娱乐",
        "绍兴新闻综合", "绍兴公共", "绍兴文化影院",
        "金华新闻综合", "金华教育科技", "金华公共频道", "金华都市农村",
        "台州新闻综合", "衢州新闻综合", "舟山新闻综合", "丽水新闻综合",
        "余姚综合", "嵊州新闻综合", "诸暨新闻综合", "海宁新闻综合", "桐乡新闻综合",
        "兰溪新闻综合", "永康新闻综合", "东阳影视生活", "建德综合",
        "上虞新闻综合", "上虞文化影视", "萧山综合", "萧山生活",
        "余杭综合", "临平新闻", "余杭未来E", "嵊泗新闻综合",
        "平湖新闻综合", "平湖民生休闲", "庆元新闻综合", "开化新闻综合",
        "文成新闻综合", "新昌新闻综合", "普陀新闻综合", "松阳综合",
        "武义新闻综合", "永嘉新闻综合", "洞头综合", "缙云新闻综合",
        "苍南新闻综合", "衢江新闻综合", "象山新闻综合", "遂昌综合",
        "青田综合", "龙泉新闻综合", "龙游新闻综合", "龙游生活娱乐",
        "云和新闻综合", "余姚姚江文化", "奉化新闻综合", "奉化生活娱乐",
        "常山新闻综合", "德清新闻综合", "德清文化生活", "新昌生活",
        "景宁新闻综合", "景宁文化旅游", "泰顺新闻综合", "海宁生活服务",
        "海盐新闻综合", "磐安新闻综合", "磐安文化生活", "南浔综合",
    ]),
]

# ---------------------------------------------------------------- 测速口径
TIMEOUT = float(os.environ.get("ZIJIA_IPTV_TIMEOUT", "8"))       # 单步请求超时（秒）：慢源直接淘汰
MIN_SPEED = float(os.environ.get("ZIJIA_IPTV_MIN_SPEED", "0"))  # 最低速率（MiB/s）：0=不淘汰，只排序（海外测速不可信，见文件头）
KEEP_PER_CHANNEL = 3          # 每台最终只留最快的几条
MAX_CANDIDATES = int(os.environ.get("ZIJIA_IPTV_MAX_CANDIDATES", "10"))  # 每台最多实测几条候选
SEGMENT_DEADLINE = 6          # 测一个分片最多花几秒
TEST_BYTES_CAP = 8 * 1024 * 1024  # 测速最多下载字节数
COMPARE_BYTES = 512 * 1024    # 假图校验：比对两个分片的前这么多字节
MIN_COMPARE = 64 * 1024       # 至少比对这么多字节全等，才算假图实锤
ADVANCE_WAIT = 8              # 列表推进校验：两次拉列表的最小间隔（秒）
FILE_STREAM_MAX = 512 * 1024 * 1024  # 直连带这么大的文件长度 = 录播文件冒充直播
BLOCKED_HOSTS = ("264788.xyz", "freetv.fun")

# 手工保留地址（台名, 地址）：这类地址只有在家里网络才打得开，海外实测
# 永远不通，所以不经实测、直接进名单，以电视实测为准。电视上播不了的，
# 把对应一行删掉即可。
# - 凤凰中文/资讯这两条是中国移动自家的 IPTV 地址（iptv-org 香港表收录），
#   只有移动网络里能开，海外与 GitHub 测都是 0。
# - 澳视澳门这条是澳门广播电视的官方地址，海外测不通，家里待验。
# - 杭州/宁波/金华这 13 台来自电视直播Pro（锋彩）解密名单：每次运行先自动
#   拉锋彩最新名单刷新这批台的地址（见 FENGCAI_NAME_MAP 与 refresh_fengcai），
#   拉不到/解不开/名单里没了才用下面这些快照地址兜底。
# 家里验死地址：在海外测得通、但在家里电视上播不了的地址，逐条拉黑，
# 爬虫永不收录（这类地址只有家里能验，机器测不出来）。
HOME_BLOCKED_URLS = {
    # 客家电视（wcetv）：2026-12-01 海外实测 0.55 MiB/s，家里电视播不了
    "https://h5cul1yar48um3t.wcetv.com/hls/hakkatv.m3u8",
}

MANUAL_KEEP = [
    ("凤凰中文", "http://223.110.245.139/ott.js.chinamobile.com/PLTV/3/224/3221226922/index.m3u8"),
    ("凤凰资讯", "http://223.110.245.167/ott.js.chinamobile.com/PLTV/3/224/3221226923/index.m3u8"),
    ("澳视澳门", "http://61.244.22.4/ch1/ch1.live/playlist.m3u8"),
    # 2026-12-01 电视直播Pro 解密名单所得：杭州/宁波是浙江广电 ZTE IPTV 平台
    # 地址，金华是金华广电官方地址；三家从机房出口都打不开（运营商 CDN 只认
    # 家庭网络），家里待验。宁波-2/3/4 是平台编号名，看了实况再改真名。
    ("杭州综合", "http://124.90.44.40:6060/010/2/00000001000000060000000000000782?virtualDomain=010.live_hls.zte.com"),
    ("杭州明珠", "http://124.90.44.40:6060/010/2/00000001000000060000000000000783?virtualDomain=010.live_hls.zte.com"),
    ("杭州生活", "http://124.90.44.40:6060/010/2/00000001000000060000000000000784?virtualDomain=010.live_hls.zte.com"),
    ("杭州影视", "http://124.90.44.40:6060/010/2/00000001000000060000000000000785?virtualDomain=010.live_hls.zte.com"),
    ("杭州少儿", "http://124.90.44.40:6060/010/2/00000001000000060000000000000786?virtualDomain=010.live_hls.zte.com"),
    ("宁波新闻综合", "http://124.90.44.40:6060/010/2/01000010000000060000000000002844?virtualDomain=010.live_hls.zte.com"),
    ("宁波-2", "http://124.90.44.40:6060/010/2/00000001000000060000000000000789?virtualDomain=010.live_hls.zte.com"),
    ("宁波-3", "http://124.90.44.40:6060/010/2/00000001000000060000000000000790?virtualDomain=010.live_hls.zte.com"),
    ("宁波-4", "http://124.90.44.40:6060/010/2/00000001000000060000000000000791?virtualDomain=010.live_hls.zte.com"),
    ("金华新闻综合", "http://live.plus.jinhua.com.cn/xwzh/playlist.m3u8"),
    ("金华教育科技", "http://live.plus.jinhua.com.cn/jykj/playlist.m3u8"),
    ("金华公共频道", "http://live.plus.jinhua.com.cn/jjsh/playlist.m3u8"),
    ("金华公共频道", "http://live.plus.jinhua.com.cn/jjsh/app/live.m3u8"),
    ("金华都市农村", "http://live2.plus.jinhua.com.cn/dsnc/playlist.m3u8"),
    ("金华都市农村", "http://live2.plus.jinhua.com.cn/dsnc/sd/live.m3u8"),
]  # 整站假源黑名单：域名或其子域名一律不要

# ---------------------------------------------------------------- 锋彩自动跟
# 杭州/宁波/金华 13 台的地址源头是电视直播Pro（锋彩）的远程名单：名单本身
# 是 GZIP 明文 JSON（无鉴权，只带 Referer），每条地址是 AES-128-CBC 密文，
# 钥匙与 IV 写死在 app 里（2026-12-01 拆包还原，详见本地拆解记录）。每次
# 运行先拉最新名单为这 13 台刷新地址，替代 MANUAL_KEEP 里的快照；任何一
# 步失败（拉不到、解不开、名单里没这个台、解出的没有普通直链）就该台回
# 退快照。只解目标台的地址，不解全表，耗时可忽略。
FENGCAI_LIST_URL = "http://pro.fengcaizb.com/channels/pro.gz"
FENGCAI_KEY = b"you!je@19rr$20y#"  # 名单地址解密主钥匙（拆包还原）
FENGCAI_IV = bytes([65, 114, 101, 121, 111, 117, 124, 62, 127, 110, 54, 38, 13, 97, 110, 63])  # 写死 IV（拆包还原，以解密脚本为准）
FENGCAI_PER_CHANNEL = 3            # 每台最多取几条新鲜直链

# 名字对照：咱们模板名 ← 锋彩名单里的台名
FENGCAI_NAME_MAP = {
    "杭州综合": "杭州-1综合",
    "杭州明珠": "杭州-2明珠",
    "杭州生活": "杭州-3生活",
    "杭州影视": "杭州-4影视",
    "杭州少儿": "杭州-5少儿",
    "宁波新闻综合": "宁波-1",
    "宁波-2": "宁波-2",
    "宁波-3": "宁波-3",
    "宁波-4": "宁波-4",
    "金华新闻综合": "金华新闻综合",
    "金华教育科技": "金华教育科技",
    "金华公共频道": "金华公共频道",
    "金华都市农村": "金华都市农村",
}

# ---- 纯 Python AES-128 解密（标准库没有 AES；只做 CBC 解密，够解锋彩地址）
_AES_SBOX = (
    0x63, 0x7c, 0x77, 0x7b, 0xf2, 0x6b, 0x6f, 0xc5, 0x30, 0x01, 0x67, 0x2b, 0xfe, 0xd7, 0xab, 0x76,
    0xca, 0x82, 0xc9, 0x7d, 0xfa, 0x59, 0x47, 0xf0, 0xad, 0xd4, 0xa2, 0xaf, 0x9c, 0xa4, 0x72, 0xc0,
    0xb7, 0xfd, 0x93, 0x26, 0x36, 0x3f, 0xf7, 0xcc, 0x34, 0xa5, 0xe5, 0xf1, 0x71, 0xd8, 0x31, 0x15,
    0x04, 0xc7, 0x23, 0xc3, 0x18, 0x96, 0x05, 0x9a, 0x07, 0x12, 0x80, 0xe2, 0xeb, 0x27, 0xb2, 0x75,
    0x09, 0x83, 0x2c, 0x1a, 0x1b, 0x6e, 0x5a, 0xa0, 0x52, 0x3b, 0xd6, 0xb3, 0x29, 0xe3, 0x2f, 0x84,
    0x53, 0xd1, 0x00, 0xed, 0x20, 0xfc, 0xb1, 0x5b, 0x6a, 0xcb, 0xbe, 0x39, 0x4a, 0x4c, 0x58, 0xcf,
    0xd0, 0xef, 0xaa, 0xfb, 0x43, 0x4d, 0x33, 0x85, 0x45, 0xf9, 0x02, 0x7f, 0x50, 0x3c, 0x9f, 0xa8,
    0x51, 0xa3, 0x40, 0x8f, 0x92, 0x9d, 0x38, 0xf5, 0xbc, 0xb6, 0xda, 0x21, 0x10, 0xff, 0xf3, 0xd2,
    0xcd, 0x0c, 0x13, 0xec, 0x5f, 0x97, 0x44, 0x17, 0xc4, 0xa7, 0x7e, 0x3d, 0x64, 0x5d, 0x19, 0x73,
    0x60, 0x81, 0x4f, 0xdc, 0x22, 0x2a, 0x90, 0x88, 0x46, 0xee, 0xb8, 0x14, 0xde, 0x5e, 0x0b, 0xdb,
    0xe0, 0x32, 0x3a, 0x0a, 0x49, 0x06, 0x24, 0x5c, 0xc2, 0xd3, 0xac, 0x62, 0x91, 0x95, 0xe4, 0x79,
    0xe7, 0xc8, 0x37, 0x6d, 0x8d, 0xd5, 0x4e, 0xa9, 0x6c, 0x56, 0xf4, 0xea, 0x65, 0x7a, 0xae, 0x08,
    0xba, 0x78, 0x25, 0x2e, 0x1c, 0xa6, 0xb4, 0xc6, 0xe8, 0xdd, 0x74, 0x1f, 0x4b, 0xbd, 0x8b, 0x8a,
    0x70, 0x3e, 0xb5, 0x66, 0x48, 0x03, 0xf6, 0x0e, 0x61, 0x35, 0x57, 0xb9, 0x86, 0xc1, 0x1d, 0x9e,
    0xe1, 0xf8, 0x98, 0x11, 0x69, 0xd9, 0x8e, 0x94, 0x9b, 0x1e, 0x87, 0xe9, 0xce, 0x55, 0x28, 0xdf,
    0x8c, 0xa1, 0x89, 0x0d, 0xbf, 0xe6, 0x42, 0x68, 0x41, 0x99, 0x2d, 0x0f, 0xb0, 0x54, 0xbb, 0x16,
)
_AES_INV_SBOX = [0] * 256
for _i, _v in enumerate(_AES_SBOX):
    _AES_INV_SBOX[_v] = _i


def _aes_gmul(a, b):
    """GF(2^8) 乘法（AES 多项式）。"""
    p = 0
    for _ in range(8):
        if b & 1:
            p ^= a
        hi = a & 0x80
        a = (a << 1) & 0xFF
        if hi:
            a ^= 0x1B
        b >>= 1
    return p


def _aes128_expand_key(key):
    """AES-128 密钥扩展 → 176 字节轮密钥。"""
    w = list(key)
    rcon = 1
    while len(w) < 176:
        t = w[-4:]
        if len(w) % 16 == 0:
            t = [_AES_SBOX[t[1]] ^ rcon, _AES_SBOX[t[2]],
                 _AES_SBOX[t[3]], _AES_SBOX[t[0]]]
            rcon = _aes_gmul(rcon, 2)
        for x in t:
            w.append(w[-16] ^ x)
    return w


def _aes128_decrypt_block(rk, block):
    """单块解密。状态按列存储：s[4*c + r] = 第 c 列第 r 行。"""
    s = [b ^ rk[160 + i] for i, b in enumerate(block)]  # 第 10 轮密钥
    for rnd in range(9, 0, -1):
        tmp = [0] * 16  # InvShiftRows：第 r 行右移 r 位
        for c in range(4):
            for r in range(4):
                tmp[4 * c + r] = s[4 * ((c - r) % 4) + r]
        s = [_AES_INV_SBOX[b] for b in tmp]  # InvSubBytes
        base = 16 * rnd  # AddRoundKey
        s = [b ^ rk[base + i] for i, b in enumerate(s)]
        tmp = [0] * 16  # InvMixColumns
        for c in range(4):
            a0, a1, a2, a3 = s[4 * c:4 * c + 4]
            tmp[4 * c + 0] = (_aes_gmul(a0, 14) ^ _aes_gmul(a1, 11)
                              ^ _aes_gmul(a2, 13) ^ _aes_gmul(a3, 9))
            tmp[4 * c + 1] = (_aes_gmul(a0, 9) ^ _aes_gmul(a1, 14)
                              ^ _aes_gmul(a2, 11) ^ _aes_gmul(a3, 13))
            tmp[4 * c + 2] = (_aes_gmul(a0, 13) ^ _aes_gmul(a1, 9)
                              ^ _aes_gmul(a2, 14) ^ _aes_gmul(a3, 11))
            tmp[4 * c + 3] = (_aes_gmul(a0, 11) ^ _aes_gmul(a1, 13)
                              ^ _aes_gmul(a2, 9) ^ _aes_gmul(a3, 14))
        s = tmp
    tmp = [0] * 16  # 末轮：InvShiftRows + InvSubBytes + AddRoundKey(0)
    for c in range(4):
        for r in range(4):
            tmp[4 * c + r] = s[4 * ((c - r) % 4) + r]
    s = [_AES_INV_SBOX[b] for b in tmp]
    return bytes(b ^ rk[i] for i, b in enumerate(s))


def _aes128_cbc_decrypt(key, iv, data):
    rk = _aes128_expand_key(key)
    out = bytearray()
    prev = iv
    for off in range(0, len(data), 16):
        blk = data[off:off + 16]
        dec = _aes128_decrypt_block(rk, blk)
        out.extend(d ^ p for d, p in zip(dec, prev))
        prev = blk
    return bytes(out)


def _fengcai_decrypt_url(enc):
    """单条锋彩地址解密：Base64 → AES-128-CBC → 去 PKCS7 填充；失败返回 None。"""
    try:
        ct = base64.b64decode(enc)
        if not ct or len(ct) % 16:
            return None
        pt = _aes128_cbc_decrypt(FENGCAI_KEY, FENGCAI_IV, ct)
        pad = pt[-1]
        if 1 <= pad <= 16:
            pt = pt[:-pad]
        return pt.decode("utf-8", "replace")
    except Exception:
        return None


def refresh_fengcai():
    """拉锋彩最新名单，为 FENGCAI_NAME_MAP 的 13 台取新鲜普通直链。

    返回 (fresh, note)：fresh = {模板名: [url...]}，只含拿到新鲜地址的台；
    note 是给 stats.txt 的一行战报。任何异常都吞在这里：fresh 为空即
    13 台全用快照，绝不让整轮运行失败。只取普通 http(s) 直链：剥掉 app
    内部的 $ 后缀标记，跳过私有协议编号、rtmp/rtsp 与 sys_ 会话包装。
    """
    total = len(FENGCAI_NAME_MAP)
    try:
        req = urllib.request.Request(
            FENGCAI_LIST_URL,
            headers={"Referer": "http://pro.fengcaizb.com",
                     "User-Agent": "okhttp/3.12.0"})
        with urllib.request.urlopen(req, timeout=15) as r:
            blob = r.read()
        doc = json.loads(gzip.decompress(blob).decode("utf-8"))
        by_title = {}
        for ch in doc.get("data") or []:
            title = (ch.get("title") or "").strip()
            if title:
                by_title.setdefault(title, []).extend(ch.get("urls") or [])
        fresh = {}
        for our_name, fc_name in FENGCAI_NAME_MAP.items():
            urls, seen = [], set()
            for enc in by_title.get(fc_name, []):
                u = _fengcai_decrypt_url(enc)
                if not u:
                    continue
                u = u.split("$", 1)[0].strip()
                low = u.lower()
                if low.startswith("sys_"):
                    continue
                if not (low.startswith("http://") or low.startswith("https://")):
                    continue
                if u not in seen:
                    seen.add(u)
                    urls.append(u)
                if len(urls) >= FENGCAI_PER_CHANNEL:
                    break
            if urls:
                fresh[our_name] = urls
        ok = len(fresh)
        return fresh, f"锋彩自动跟：刷新成功 {ok} 台，未刷新 {total - ok} 台用快照"
    except Exception as e:
        return {}, f"锋彩自动跟：失败（{type(e).__name__}: {e}），{total} 台全用快照"

ADVANCE_EXEMPT_HOSTS = ("cztv.com", "cztvcloud.com")  # 推进校验豁免：浙江广电官方云（cztv/中国蓝云），从海外看列表是冻结的（时移/区域策略），家里能看；只豁免"不推进"这一关，测速与假图照查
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
    # 浙江全套的各种叫法（聚合源里写法不一，统一到模板名）
    "浙江经济": "浙江经济生活",
    "浙江经视": "浙江经济生活",
    "浙江钱江": "浙江钱江都市",
    "钱江都市": "浙江钱江都市",
    "浙江教科": "浙江教育科技",
    "浙江教科影视": "浙江教育科技",
    "浙江教育": "浙江教育科技",
    "浙江民生": "浙江民生休闲",
    # 台湾台名归一（同一路信号在各源里叫法不一，统一到模板名）
    "TVBSASIA": "TVBS亚洲",
    "TVBS新闻台": "TVBS新闻",
    "台视新闻": "台视",
    "三立": "三立新闻",
    "TTV": "台视",
    "CTV": "中视",
    "CTS": "华视",
    "FTV": "民视",
    "PTS": "公视",
    "HAKKATV": "客家电视",
    "TTVNEWS": "台视新闻",
    # 港澳台英文台名（iptv-org 地区列表里的写法）
    "JADE": "翡翠台",
    "PHOENIXCHINESECHANNEL": "凤凰中文",
    "PHOENIXINFONEWSCHANNEL": "凤凰资讯",
    "TDMOUMUN": "澳视澳门",
    "杭州明珠影院": "杭州明珠",
    "绍兴电视台公共": "绍兴公共", "绍兴公共频道": "绍兴公共",
    "湖州公共民生": "湖州公共",
    "建德综合频道": "建德综合",
    "余姚新闻": "余姚",
    "缙云": "缙云新闻",
    "庆元": "庆元新闻",
    "青田电视台": "青田",
    "萧山新闻": "萧山",
    "嵊泗": "嵊泗新闻",
    "文成": "文成新闻",
    "象山": "象山新闻",
    "绍兴文化影视": "绍兴文化影院",
    "上虞文化影院": "上虞文化影视",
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
def _quote_url(url):
    """把 URL 里的中文等非 ASCII 字符转义（有些源地址带 ?id=翡翠台 这类
    原生中文，不转义 urllib 直接抛 UnicodeEncodeError、候选被误判死）。"""
    return urllib.parse.quote(url, safe=":/?#[]@!$&'()*+,;=%")


def fetch_text(url, timeout=30):
    req = urllib.request.Request(_quote_url(url), headers=UA)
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
    if url in HOME_BLOCKED_URLS:
        return False
    if not url.startswith(("http://", "https://")):
        return False
    host = urllib.parse.urlparse(url).hostname or ""
    if ":" in host:
        return False
    if any(host == b or host.endswith("." + b) for b in BLOCKED_HOSTS):
        return False
    if _is_ip(host):
        return ipaddress.ip_address(host).version == 4
    return True


# ---------------------------------------------------------------- 测速与校验
def _fetch_playlist(url):
    """拉一个播放列表回来（最多 512KB）；不是列表返回 None，网络错误抛异常。
    返回 (文本, 跳转后的最终地址)——相对分片要按最终地址拼接。"""
    req = urllib.request.Request(_quote_url(url), headers=UA)
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        body = r.read(512 * 1024)
        ctype = (r.headers.get("Content-Type") or "").lower()
        final_url = r.geturl()
    text = body.decode("utf-8", "ignore")
    if text.lstrip().startswith("#EXTM3U") or "mpegurl" in ctype \
            or url.split("?")[0].endswith((".m3u8", ".m3u")):
        return text, final_url
    return None


def _playlist_parts(text, base_url):
    """拆播放列表：返回 (序列号, [分片绝对地址], 是否带结束标记, 目标时长, [嵌套列表绝对地址])。"""
    seq, td = 0, 0
    endlist = "#EXT-X-ENDLIST" in text
    m = re.search(r"#EXT-X-MEDIA-SEQUENCE:(\d+)", text)
    if m:
        seq = int(m.group(1))
    m = re.search(r"#EXT-X-TARGETDURATION:(\d+)", text)
    if m:
        td = int(m.group(1))
    segs, nested = [], []
    expect_variant = False
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("#"):
            if line.startswith("#EXT-X-STREAM-INF"):
                expect_variant = True  # 下一行是子列表地址，不管后缀是什么
            continue
        absu = urllib.parse.urljoin(base_url, line)
        if expect_variant or line.split("?")[0].endswith((".m3u8", ".m3u")):
            nested.append(absu)
        else:
            segs.append(absu)
        expect_variant = False
    return seq, segs, endlist, td, nested


def _download_timed(url, deadline_s, cap, keep_prefix=0):
    """下载并计时，返回 (总字节, 耗时, 前缀字节)。拉不满 cap 也按实收字节算速率。"""
    req = urllib.request.Request(_quote_url(url), headers=UA)
    t0 = time.monotonic()
    total = 0
    prefix = bytearray()
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        while total < cap:
            if time.monotonic() - t0 > deadline_s:
                break
            chunk = r.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if len(prefix) < keep_prefix:
                prefix += chunk[: keep_prefix - len(prefix)]
    return total, max(time.monotonic() - t0, 0.001), bytes(prefix)


def _download_bytes(url, cap):
    """下载 url 最多 cap 字节，返回 bytes（失败抛异常）。"""
    req = urllib.request.Request(_quote_url(url), headers=UA)
    data = bytearray()
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        while len(data) < cap:
            chunk = r.read(min(65536, cap - len(data)))
            if not chunk:
                break
            data += chunk
    return bytes(data)


def measure(url):
    """实拉一个候选过三道关，返回 (状态, 速率MiB/s, 延迟s)。

    状态：ok=三关全过；speed=死/慢（测速淘汰）；fake=假源实锤（假图淘汰）；
    stale=非真直播实锤（列表不推进淘汰）。假源实锤包括：回的是 mp4 文件、
    直连带超大文件长度（录播文件冒充直播）、两个相隔分片字节完全相同
    （静态图轮播）。非真直播实锤包括：列表带结束标记（录播/点播）、
    隔几秒重拉列表后序列号与分片表纹丝不动。
    拿不到实锤证据时一律放行——宁可放过，不可误杀。
    """
    try:
        t0 = time.monotonic()
        req = urllib.request.Request(_quote_url(url), headers=UA)
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            head = r.read(65536)
            ttfb = time.monotonic() - t0
            final_url = r.geturl()
            ctype = (r.headers.get("Content-Type") or "").lower()
            clen = r.headers.get("Content-Length")
            if "video/mp4" in ctype:
                return "fake", 0.0, ttfb
            head_text = head.decode("utf-8", "ignore")
            is_list = head_text.lstrip().startswith("#EXTM3U") or "mpegurl" in ctype \
                or url.split("?")[0].endswith((".m3u8", ".m3u"))
            if not is_list:
                # 直连流：带超大文件长度的是录播文件冒充直播，淘汰；
                # 其余（flv/ts 流）没有列表和分片可校验，过测速即算过。
                if clen and clen.isdigit() and int(clen) > FILE_STREAM_MAX:
                    return "fake", 0.0, ttfb
                total = len(head)
                start = time.monotonic()
                while total < TEST_BYTES_CAP and time.monotonic() - start < SEGMENT_DEADLINE:
                    chunk = r.read(65536)
                    if not chunk:
                        break
                    total += len(chunk)
                elapsed = time.monotonic() - t0
                if total < 65536:
                    return "speed", 0.0, ttfb
                sp = total / 1048576.0 / elapsed
                return ("ok" if sp >= MIN_SPEED else "speed"), sp, ttfb
            body = head
            while len(body) < 512 * 1024:
                chunk = r.read(65536)
                if not chunk:
                    break
                body += chunk
        text = body.decode("utf-8", "ignore")

        # 主列表只有嵌套列表没有分片时，跟进一层到媒体列表
        # 相对地址一律按跳转后的最终地址拼接（短链/跳转源不这么拼会全错）
        media_url = final_url
        seq1, segs, endlist, td, nested = _playlist_parts(text, final_url)
        if not segs:
            if not nested:
                return "speed", 0.0, ttfb
            got = _fetch_playlist(nested[0])
            if got is None:
                return "speed", 0.0, ttfb
            text_n, media_url = got
            seq1, segs, endlist, td, _n = _playlist_parts(text_n, media_url)
            if not segs:
                return "speed", 0.0, ttfb
        if endlist:
            return "stale", 0.0, ttfb  # 带结束标记 = 录播/点播，不是直播

        # 第一关：测速（拉第一个分片，顺手留前缀给假图校验比对）
        total, elapsed, prefix = _download_timed(
            segs[0], SEGMENT_DEADLINE, TEST_BYTES_CAP, COMPARE_BYTES)
        if total < 65536:
            return "speed", 0.0, ttfb
        sp = total / 1048576.0 / elapsed
        if sp < MIN_SPEED:
            return "speed", sp, ttfb

        # 第二关：假图校验（取离得最远的另一个分片，内容全等 = 静态图轮播）
        others = [s for s in segs[1:] if s != segs[0]]
        if others:
            try:
                data2 = _download_bytes(others[-1], COMPARE_BYTES)
                n = min(len(prefix), len(data2))
                if n >= MIN_COMPARE and prefix[:n] == data2[:n]:
                    return "fake", sp, ttfb
            except Exception:
                pass  # 取不到第二片 = 没证据，不淘汰

        # 第三关：列表推进校验（隔几秒重拉列表，序列与分片表必须有变化）
        wait_s = ADVANCE_WAIT
        if td:
            wait_s = max(ADVANCE_WAIT, min(td + 4, 20))
        time.sleep(wait_s)
        try:
            got2 = _fetch_playlist(media_url)
            text2 = got2[0] if got2 is not None else None
        except Exception:
            text2 = None
        if text2 is not None:
            seq2, segs2, _e2, _t2, _n2 = _playlist_parts(text2, media_url)
            if seq2 == seq1 and segs2 == segs:
                mhost = urllib.parse.urlparse(media_url).hostname or ""
                if any(mhost == h or mhost.endswith("." + h) for h in ADVANCE_EXEMPT_HOSTS):
                    # 豁免名单：列表冻结是海外视角的假象，但必须拿替代证据——
                    # 尾片真能下载且与首片内容不同，证明窗口两头都是真画面；
                    # 拿不出证据照判 stale，垃圾不放行。
                    tail = [s for s in segs[1:] if s != segs[0]]
                    proven = False
                    if tail:
                        try:
                            data_t = _download_bytes(tail[-1], COMPARE_BYTES)
                            n_t = min(len(prefix), len(data_t))
                            proven = n_t >= MIN_COMPARE and prefix[:n_t] != data_t[:n_t]
                        except Exception:
                            proven = False
                    if not proven:
                        return "stale", sp, ttfb
                else:
                    return "stale", sp, ttfb
        return "ok", sp, ttfb
    except Exception:
        return "speed", 0.0, 0.0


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

    # 3) 并发实测（带全局软上限，超时就用已完成的结果）
    results = {}      # url → (speed, latency)：三关全过
    rejects = {}      # url → "fake" / "stale"：拿到实锤的假源
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(measure, u): u for u in jobs}
        try:
            for fut in as_completed(futs, timeout=GLOBAL_DEADLINE):
                status, sp, la = fut.result()
                u = futs[fut]
                if status == "ok":
                    results[u] = (sp, la)
                elif status in ("fake", "stale"):
                    rejects[u] = status
        except TimeoutError:
            print(f"达到全局时限 {GLOBAL_DEADLINE}s，未测完的部分跳过", flush=True)
        for fut in futs:
            fut.cancel()

    # 4) 每台按 速率→延迟 排序，留最快的 KEEP 条；淘汰按原因分开计数
    kept = {}         # 台名 → [(url, speed, latency)...]
    stat_rows = []
    total_found = total_tested = total_kept = 0
    total_speed = total_fake = total_stale = 0
    for group, nm in template:
        found = len(candidates.get(nm, []))
        tested_urls = per_channel[nm]
        good = []
        n_fake = n_stale = 0
        for u in tested_urls:
            if u in results:
                sp, la = results[u]
                good.append((u, sp, la))
            elif rejects.get(u) == "fake":
                n_fake += 1
            elif rejects.get(u) == "stale":
                n_stale += 1
        n_speed = len(tested_urls) - len(good) - n_fake - n_stale
        good.sort(key=lambda x: (-x[1], x[2]))
        good = good[:KEEP_PER_CHANNEL]
        kept[nm] = good
        total_found += found
        total_tested += len(tested_urls)
        total_kept += len(good)
        total_speed += n_speed
        total_fake += n_fake
        total_stale += n_stale
        stat_rows.append(
            f"{nm}: 候选 {found}，实测 {len(tested_urls)}，保留 {len(good)}，"
            f"测速淘汰 {n_speed}，假图淘汰 {n_fake}，列表不推进淘汰 {n_stale}"
        )
        print(stat_rows[-1], flush=True)

    # 4.4) 锋彩自动跟：杭州/宁波/金华 13 台先拉锋彩最新名单刷新地址。
    #      refresh_fengcai 内部吞掉一切异常且自带 15 秒超时，拉不到就返回
    #      空 dict，下一步自动回退快照；已超全局时限则直接跳过，不添乱。
    if time.monotonic() - t_start > GLOBAL_DEADLINE:
        fengcai_fresh = {}
        fengcai_note = f"锋彩自动跟：已超全局时限，跳过刷新，未刷新 {len(FENGCAI_NAME_MAP)} 台用快照"
    else:
        fengcai_fresh, fengcai_note = refresh_fengcai()
    print(fengcai_note, flush=True)

    # 4.5) 手工保留地址：不经实测直接并入（去重），以电视实测为准。
    #      锋彩 13 台：拿到新鲜地址的台用新鲜地址替代该台全部快照条目，
    #      没拿到的台快照原样保留；凤凰/澳视等其余手工保留不受影响。
    effective_manual = []
    fresh_emitted = set()
    for nm, u in MANUAL_KEEP:
        if nm in fengcai_fresh:
            if nm not in fresh_emitted:
                fresh_emitted.add(nm)
                effective_manual.extend((nm, fu) for fu in fengcai_fresh[nm])
            continue
        effective_manual.append((nm, u))
    for nm, fus in fengcai_fresh.items():
        if nm not in fresh_emitted:  # 防呆：快照里没条目的台，新鲜地址也并入
            effective_manual.extend((nm, fu) for fu in fus)
    manual_total = 0
    for nm, u in effective_manual:
        have = {x[0] for x in kept.get(nm, [])}
        if u not in have:
            kept.setdefault(nm, []).append((u, 0.0, 0.0))
            manual_total += 1
            total_kept += 1
    if manual_total:
        stat_rows.append(f"手工保留地址 {manual_total} 条（不经海外实测，以电视实测为准）")
    stat_rows.append(fengcai_note)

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
        f"测速口径: 超时 {TIMEOUT:g} 秒 / 最低速率 {MIN_SPEED:g} MiB/s（0=不淘汰只排序） / 每台留 {KEEP_PER_CHANNEL} 条 / 每台最多测 {MAX_CANDIDATES} 条 / 假图与列表推进校验 开",
        "",
        "== 抓取源 ==",
        *src_stats,
        "",
        f"== 汇总 ==\n模板台数 {len(template)}，候选合计 {total_found}，实测 {total_tested}，最终保留 {total_kept} 条（{sum(1 for v in kept.values() if v)} 个台有可用源）；淘汰明细：测速 {total_speed}，假图 {total_fake}，列表不推进 {total_stale}",
        "",
        "== 每台明细 ==",
        *stat_rows,
    ]
    with open(os.path.join(OUTDIR, "stats.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(stats) + "\n")
    print(stats[8], flush=True)
    print(f"完成，用时 {elapsed:.0f} 秒", flush=True)


if __name__ == "__main__":
    main()
