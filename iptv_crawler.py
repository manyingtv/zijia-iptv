#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
自家直播爬虫 — 公开直播源聚合 + 测速 + 真直播校验（GitHub Actions 版）

做的事：
  1. 从公开大聚合直播列表抓取全部频道（m3u / txt 两种格式都认），
     频道名清洗归一（去高清/4K/频道/直播等噪声词、括号内容、分隔符，
     含港澳台英文台名、浙江全套各种叫法的别名对表），只保留自家
     频道模板里的 222 个台（央视 19 + 卫视 35 + 地方精选 38 + 浙江
     全套 8 + 台湾 41 + 浙江地方 81），模板外的台一律丢弃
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
import datetime
import ipaddress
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
    # 2026-12-04 精品源置顶（用户拍板）：候选池按源表顺序填、每台最多测 20 条，
    # 排后面轮不上测；精品源放前面优先测，好坏仍由三道关筛。
    ("zyq1120", "https://raw.githubusercontent.com/zyq1120/iptv-playlist/main/iptv.m3u"),  # 精品源 +126
    ("CHINA-IPTV", "https://raw.githubusercontent.com/xisohi/CHINA-IPTV/main/TV/live.txt"),  # 精品源 +93
    ("RyuKyou", "https://raw.githubusercontent.com/RyuKyou/personal-iptv-config/main/lives/chinese.m3u"),  # 精品源 +5
    # 2026-12-04 晚新增精品（用户拍板）：hujingguang 个人维护、15 分钟自动更新，
    # 量小但独家货真（验时 12 条独家、给 6 个缺台供货、大半是港澳台）；港澳分文件单列便于看供货。
    ("hujingguang", "https://raw.githubusercontent.com/hujingguang/ChinaIPTV/main/cnTV_AutoUpdate.m3u8"),  # 精品源
    ("hujingguang-hk", "https://raw.githubusercontent.com/hujingguang/ChinaIPTV/main/HongKong.m3u8"),  # 精品源（香港分文件）
    ("hujingguang-mo", "https://raw.githubusercontent.com/hujingguang/ChinaIPTV/main/Macao.m3u8"),  # 精品源（澳门分文件）
    ("Guovin", "https://raw.githubusercontent.com/Guovin/iptv-api/gd/output/result.m3u"),  # 主力（供货最多）
    # 2026-12-04 晚新增主力（用户拍板）：yyyr-otz 是 iptv-api 的另一实例、机器聚合非精选，
    # 不算精品；但池子与 Guovin 不同，验时 534 条独家新货、能补 44 个缺台，当主力扩容用。
    ("yyyr-otz", "https://raw.githubusercontent.com/yyyr-otz/iptv-api/master/output/result.m3u"),  # 主力（iptv-api 实例）
    ("suxuang", "https://raw.githubusercontent.com/suxuang/myIPTV/main/ipv4.m3u"),  # 主力
    ("zbefine", "https://raw.githubusercontent.com/zbefine/iptv/main/iptv.m3u"),  # 主力
    ("beijing-unicom", "https://raw.githubusercontent.com/qwerttvv/Beijing-IPTV/master/IPTV-Unicom.m3u"),
    ("vbskycn", "https://raw.githubusercontent.com/vbskycn/iptv/master/tv/iptv4.m3u"),
    ("vbskycn-txt", "https://raw.githubusercontent.com/vbskycn/iptv/master/tv/iptv4.txt"),
    ("iptv-org-cn", "https://iptv-org.github.io/iptv/countries/cn.m3u"),
    ("iptv-org-hk", "https://iptv-org.github.io/iptv/countries/hk.m3u"),
    ("iptv-org-mo", "https://iptv-org.github.io/iptv/countries/mo.m3u"),
    ("iptv-org-tw", "https://iptv-org.github.io/iptv/countries/tw.m3u"),
    ("YanG-1989", "https://raw.githubusercontent.com/YanG-1989/m3u/main/Gather.m3u"),
    # 2026-12-04 扩源（全部实拉验过，括号内为现行 11 源没有的新候选数）：源只管供货，好坏由三道关筛；
    # 名单里混到的黑名单站地址（freetv.fun 等）由 BLOCKED_HOSTS 进门拦截，进不了候选池。
    ("aptv", "https://raw.githubusercontent.com/Kimentanm/aptv/master/m3u/iptv.m3u"),  # +17
    ("imDazui-5000", "https://raw.githubusercontent.com/imDazui/Tvlist-awesome-m3u-m3u8/master/m3u/5000%E4%B8%AA%E7%9B%B4%E6%92%AD%E6%BA%90%E5%85%A8%E9%83%A8%E6%9C%89%E6%95%88.m3u"),  # +43
    ("imDazui-ahyd", "https://raw.githubusercontent.com/imDazui/Tvlist-awesome-m3u-m3u8/master/m3u/%E5%AE%89%E5%BE%BD%E7%A7%BB%E5%8A%A8.m3u"),  # +32
    ("Auroragzyx", "https://raw.githubusercontent.com/Auroragzyx/tvbox-iptv/main/cn_hk_tw.m3u"),  # +218
    ("spider-live", "https://raw.githubusercontent.com/spider-man-git/iptv-overseas/main/live.m3u"),  # +50
    ("spider-domestic", "https://raw.githubusercontent.com/spider-man-git/iptv-overseas/main/domestic.m3u"),  # +48
]

# 频道模板：(分组名, [台名...])，顺序就是输出顺序。模板外的台不要。
TEMPLATE = [
    ("📺央视频道", [
        "CCTV-1", "CCTV-2", "CCTV-3", "CCTV-4", "CCTV-5", "CCTV-5+",
        "CCTV-6", "CCTV-7", "CCTV-8", "CCTV-9", "CCTV-10", "CCTV-11",
        "CCTV-12", "CCTV-13", "CCTV-14", "CCTV-15", "CCTV-16", "CCTV-17",
        "CETV-1",
    ]),
    ("📡卫视频道", [
        "湖南卫视", "浙江卫视", "江苏卫视", "东方卫视", "北京卫视", "广东卫视",
        "深圳卫视", "安徽卫视", "山东卫视", "四川卫视", "河南卫视", "湖北卫视",
        "天津卫视", "重庆卫视", "江西卫视", "东南卫视", "贵州卫视", "广西卫视",
        "云南卫视", "陕西卫视", "辽宁卫视", "吉林卫视", "黑龙江卫视", "内蒙古卫视",
        "宁夏卫视", "青海卫视", "新疆卫视", "西藏卫视", "山西卫视", "河北卫视",
        "福建卫视", "海南卫视", "甘肃卫视", "香港卫视", "大湾区卫视", "兵团卫视",
        "延边卫视", "厦门卫视", "三沙卫视",
    ]),
    ("🏠浙江全套", [
        "浙江经济生活", "浙江钱江都市", "浙江教育科技", "浙江民生休闲", "浙江公共新闻", "之江纪录",
        "浙江国际", "浙江少儿", "浙江新闻",
    ]),
    ("🏯浙江地方", [
        "杭州综合", "杭州明珠", "杭州生活", "杭州影视", "杭州少儿", "宁波新闻综合",
        "宁波-2", "宁波-3", "宁波-4", "温州新闻综合", "温州经济科教", "温州都市生活",
        "温州公共", "嘉兴新闻综合", "湖州新闻综合", "湖州公共", "湖州文化娱乐", "绍兴新闻综合",
        "绍兴公共", "绍兴文化影院", "金华新闻综合", "金华教育科技", "金华公共频道", "金华都市农村",
        "台州新闻综合", "衢州新闻综合", "舟山新闻综合", "丽水新闻综合", "余姚综合", "嵊州新闻综合",
        "诸暨新闻综合", "海宁新闻综合", "桐乡新闻综合", "兰溪新闻综合", "永康新闻综合", "东阳影视生活",
        "建德综合", "上虞新闻综合", "上虞文化影视", "萧山综合", "萧山生活", "余杭综合",
        "临平新闻", "余杭未来E", "嵊泗新闻综合", "平湖新闻综合", "平湖民生休闲", "庆元新闻综合",
        "开化新闻综合", "文成新闻综合", "新昌新闻综合", "普陀新闻综合", "松阳综合", "武义新闻综合",
        "永嘉新闻综合", "洞头综合", "缙云新闻综合", "苍南新闻综合", "衢江新闻综合", "象山新闻综合",
        "遂昌综合", "青田综合", "龙泉新闻综合", "龙游新闻综合", "龙游生活娱乐", "云和新闻综合",
        "余姚姚江文化", "奉化新闻综合", "奉化生活娱乐", "常山新闻综合", "德清新闻综合", "德清文化生活",
        "新昌生活", "景宁新闻综合", "景宁文化旅游", "泰顺新闻综合", "海宁生活服务", "海盐新闻综合",
        "磐安新闻综合", "磐安文化生活", "南浔综合", "淳安综合", "江山综合", "柯桥新闻综合",
        "舟山公共生活", "舟山群岛旅游", "新昌休闲影视",
    ]),
    ("🗺️华东", [
        "上海新闻综合", "东方影视", "第一财经", "江苏新闻", "南京新闻综合", "苏州新闻综合",
        "无锡新闻综合", "南京教科", "溧水新闻", "新沂新闻", "南通新闻", "新沂生活",
        "苏州文化生活", "苏州社会经济", "靖江新闻", "淮安新闻", "苏州生活资讯", "南京十八",
        "无锡经济", "句容生活", "无锡娱乐", "无锡生活", "无锡都市资讯", "滨海新闻",
        "句容新闻", "镇江新闻", "南京少儿", "涟水电视台", "苏州电影娱乐", "镇江二套社会民生",
        "南京生活", "南通崇川", "宜兴新闻", "宿迁公共", "常州公共", "常州生活",
        "常州都市", "徐州新闻综合", "连云港公共", "南京娱乐", "南京信息", "张家港新闻",
        "句容影院", "常熟民生", "安徽新闻", "固镇新闻", "亳州农村", "涡阳新闻",
        "六安新闻", "六安公共", "滁州科教", "铜陵新闻", "宿州新闻", "池州公共",
        "黄山新闻", "滁州新闻", "滁州公共", "宿州科教", "宿州公共", "池州新闻",
        "芜湖新闻", "芜湖生活", "芜湖公共", "亳州新闻", "芜湖教育", "淮南新闻",
        "南昌新闻综合", "新余新闻", "新余公共", "福建新闻综合", "福州新闻综合", "三明新闻",
        "福州少儿", "福州生活", "漳州新闻", "龙岩公共", "三明公共", "山东新闻",
        "烟台影视", "德州图文", "烟台公共", "烟台新闻", "烟台经济科技", "菏泽新闻",
        "菏泽经济生活", "枣庄新闻", "枣庄教育", "枣庄公共", "滨州新闻", "滨州公共电视剧",
    ]),
    ("🗺️华北", [
        "北京新闻", "北京财经", "北京生活", "天津新闻", "石家庄新闻综合", "邯郸公共",
        "邯郸科技教育", "邯郸新闻", "滦平新闻", "邯郸科教", "邢台生活", "承德新闻",
        "衡水公共", "衡水新闻", "邢台综合", "清河经济综艺", "清河新闻", "太谷新闻",
        "晋中公共", "呼和浩特新闻综合", "乌兰察布新闻", "巴彦淖尔新闻", "鄂尔多斯新闻", "包头新闻",
        "赤峰新闻",
    ]),
    ("🗺️华南", [
        "广东珠江", "广东新闻", "广东体育", "广州综合", "广州新闻", "深圳都市",
        "东莞新闻综合", "广州影视", "阳江公共", "河源公共", "广州法治", "广州竞赛",
        "珠海生活", "深圳少儿", "南宁新闻综合", "南宁影视娱乐", "南宁都市生活", "南宁公共",
        "海南新闻", "海南少儿", "海南自贸", "海南文旅", "海南公共", "南国都市",
    ]),
    ("🗺️华中", [
        "河南新闻", "新乡县电视台", "洛阳科教", "开封新闻", "开封文化旅游", "焦作教育",
        "焦作公共", "湖北综合", "武汉新闻综合", "荆门新闻", "武汉一台新闻", "十堰新闻",
        "武汉文体", "武汉经济", "武汉外语", "湖南都市", "长沙新闻综合", "长沙政法",
        "衡阳新闻", "长沙女性", "湘潭新闻", "湘潭公共",
    ]),
    ("🗺️东北", [
        "朝阳新闻", "辉南新闻", "通化县", "珲春新闻", "舒兰新闻", "白山公共",
        "延边2", "延边朝鲜语", "白城新闻", "哈尔滨新闻综合", "哈尔滨影视", "哈尔滨娱乐",
        "哈尔滨生活", "七台河新闻", "哈尔滨都市咨询", "七台河民生社教",
    ]),
    ("🗺️西南", [
        "四川新闻", "泸县新闻", "金川新闻", "汶川新闻", "广安公共", "旺苍新闻",
        "松潘新闻", "雅安新闻", "广元公共", "乐山新闻", "德阳新闻", "德阳公共",
        "绵阳科技", "攀枝花新闻", "内江公共", "内江科教", "成都高新电视", "重庆新闻",
        "昆明新闻综合", "文山州公共", "文山州新闻", "黔西南", "黔西南公共",
    ]),
    ("🗺️西北", [
        "西安新闻综合", "西安都市", "西安商务资讯", "西安丝路", "西宁新闻综合", "兵团八师石河子新闻",
        "哈密二套", "哈密三套", "伊犁维吾尔", "伊犁哈萨克", "伊犁经济法制", "兵团五师双河新闻",
    ]),
    ("🏝️台湾", [
        "台视", "台视新闻", "中视", "中视新闻", "华视", "华视新闻",
        "民视", "民视新闻", "民视第一台", "公视", "公视台语", "公视3台",
        "TVBS亚洲", "TVBS新闻", "TVBS欢乐", "中天新闻", "中天综合", "中天娱乐",
        "东森新闻", "东森财经新闻", "东森超视", "东森综合", "东森戏剧", "东森电影",
        "东森洋片", "三立新闻", "三立台湾", "三立都会", "三立戏剧", "年代新闻",
        "非凡新闻", "寰宇新闻", "纬来体育", "纬来电影", "八大综合", "八大戏剧",
        "大爱", "大爱二台", "人间卫视", "原住民电视", "客家电视",
    ]),
    ("🌉港澳", [
        "翡翠台", "明珠台", "无线新闻台", "TVB Plus", "J2", "ViuTV", "ViuTV6",
        "HOY TV", "HOY资讯台", "港台电视31", "港台电视32", "香港卫视", "有线新闻",
        "凤凰中文", "凤凰资讯", "凤凰香港", "凤凰电影",
        "澳视澳门", "澳门卫视", "莲花卫视", "澳门体育", "澳门综艺",
    ]),
]# ---------------------------------------------------------------- 测速口径
TIMEOUT = float(os.environ.get("ZIJIA_IPTV_TIMEOUT", "8"))       # 单步请求超时（秒）：慢源直接淘汰
MIN_SPEED = float(os.environ.get("ZIJIA_IPTV_MIN_SPEED", "0"))  # 最低速率（MiB/s）：0=不淘汰，只排序（海外测速不可信，见文件头）
KEEP_PER_CHANNEL = 3          # 每台最终只留最快的几条
MAX_CANDIDATES = int(os.environ.get("ZIJIA_IPTV_MAX_CANDIDATES", "20"))  # 每台最多实测几条候选（2026-12-04 用户拍板 10→20：源表扩到 21 家后大台候选 20~30 条，测 10 条后面一半轮不上）
SEGMENT_DEADLINE = 6          # 测一个分片最多花几秒
TEST_BYTES_CAP = 8 * 1024 * 1024  # 测速最多下载字节数
COMPARE_BYTES = 512 * 1024    # 假图校验：比对两个分片的前这么多字节
MIN_COMPARE = 64 * 1024       # 至少比对这么多字节全等，才算假图实锤
ADVANCE_WAIT = 8              # 列表推进校验：两次拉列表的最小间隔（秒）
FILE_STREAM_MAX = 512 * 1024 * 1024  # 直连带这么大的文件长度 = 录播文件冒充直播
# satellitepull.cnr.cn 是央广的广播分发网，全是只有声音没有画面的广播流，
# 曾顶着「北京新闻」「福建新闻综合」的名字混进名单（电视上只显示占位图），
# 整站不要。
BLOCKED_HOSTS = ("264788.xyz", "freetv.fun", "satellitepull.cnr.cn")

# 手工保留地址（台名, 地址）：只有家里网络才打得开、海外实测永远不通的
# 地址，不经实测直接进名单，以电视实测为准的机制（机制保留，当前为空）。
# 2026-12-01 结案：先后放过 18 条（凤凰中文/资讯的移动 OTT 地址、澳视澳门
# 官方地址、杭州/宁波的浙江广电中兴平台地址、金华广电官方地址），用户电视
# 实测一个都播不了，已全部撤下。上面这几类地址勿再加回——运营商平台与
# 官方地址在普通家庭宽带上就是不通，与地址新旧无关。
# 家里验死地址：在海外测得通、但在家里电视上播不了的地址，逐条拉黑，
# 爬虫永不收录（这类地址只有家里能验，机器测不出来）。
HOME_BLOCKED_URLS = {
    # 客家电视（wcetv）：2026-12-01 海外实测 0.55 MiB/s，家里电视播不了
    "https://h5cul1yar48um3t.wcetv.com/hls/hakkatv.m3u8",
}

# ---------------------------------------------------------------- 黑名单外置
# 运行时黑名单 = 上面的内置名单 + 仓库根目录 blocklist.txt 的追加项。
# 以后拉黑一个站或一条地址，只改 blocklist.txt 那个小文件即可，不用再换
# 整个脚本。文件格式：一行一条——
#   host:域名      该域名及其子域名全拦
#   url:完整地址   只拦这一条
# 以 # 开头的是注释行。文件不存在时只用内置名单，不报错。
_RT_BLOCKED_HOSTS = set(BLOCKED_HOSTS)
_RT_BLOCKED_URLS = set(HOME_BLOCKED_URLS)
_BLOCKLIST_FILE_COUNT = [0]


def _load_blocklist_file():
    for base in (os.path.dirname(os.path.abspath(__file__)), os.getcwd()):
        path = os.path.join(base, "blocklist.txt")
        if not os.path.isfile(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    kind, _, val = line.partition(":")
                    kind, val = kind.strip().lower(), val.strip()
                    if not val:
                        continue
                    if kind == "host":
                        _RT_BLOCKED_HOSTS.add(val.lower())
                        _BLOCKLIST_FILE_COUNT[0] += 1
                    elif kind == "url":
                        _RT_BLOCKED_URLS.add(val)
                        _BLOCKLIST_FILE_COUNT[0] += 1
        except OSError:
            pass
        return


_load_blocklist_file()

MANUAL_KEEP = [
    # 湖州传媒官方流（hzcm-live.media.hugd.com 签名地址，有效期至 2042 年）：国内 CDN，
    # GitHub 海外机房测速过不去、每轮被第一关冤杀；2026-12-04 用户家里实测三台第一条全通，免测直入。
    ("湖州新闻综合", "https://hzcm-live.media.hugd.com/3f5fa7d64c7c46a38c6bd8ad35e836cc/65128273761b4731ae53729ea6dcf932.m3u8?auth_key=2277598215-9d21c15111244bea8d298c361d31a72e-0-d031198f58d44b0e91ba2e3f3b188865"),
    ("湖州公共", "https://hzcm-live.media.hugd.com/1e6b554b9ab74513958c0e1ffe664d22/9acaa7634309494cb29a85eb12136607.m3u8?auth_key=2272900830-9a2389b8bf4e49d580d4ad807423d326-0-ea78a5c7a678c436263582d368f5009e"),
    ("湖州文化娱乐", "https://hzcm-live.media.hugd.com/613c47f0ab0d4eaa98b21378d0db6ded/0051d31c9dd543a7825eea4e49675b2a.m3u8?auth_key=2277598059-0a5ebfa1c0dc4671b42a60810fc37039-0-fa625b7d1feab612062453c12e3c8887"),
]  # 手工保留：不经海外实测直接并入成品，以用户家里/电视实测为准
ADVANCE_EXEMPT_HOSTS = ("cztv.com", "cztvcloud.com")  # 推进校验豁免：浙江广电官方云（cztv/中国蓝云），从海外看列表是冻结的（时移/区域策略），家里能看；只豁免"不推进"这一关，测速与假图照查
WORKERS = 24                  # 并发测速线程数（克制，别把源站打挂）
GLOBAL_DEADLINE = 25 * 60     # 全局软上限（秒）：超时就用已测完的结果出文件，不挂死
OUTDIR = os.environ.get("ZIJIA_IPTV_OUTDIR", ".")
MAX_CHANNELS = int(os.environ.get("ZIJIA_IPTV_MAX_CHANNELS", "0"))  # >0 时只测前 N 个台（本地冒烟用）
RUN_MODE = os.environ.get("ZIJIA_IPTV_MODE", "auto").strip().lower()  # 跑法：auto/full/incremental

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
    # 2026-12-01 台湾扩容补的对表（多为 iptv-org 英文名与各源的别称，
    # 此前这些流名字对不上、采不到：华视新闻/东森财经/三立新闻等）
    "CTSNEWS": "华视新闻",
    "EBCNEWS": "东森新闻",
    "EBCFINANCIALNEWS": "东森财经新闻",
    "EBCFOREIGNMOVIE": "东森洋片",
    "SETNEWS": "三立新闻",
    "TVBSNEWS": "TVBS新闻",
    "FTVONE": "民视第一台",
    "DAAI1": "大爱",
    "DAAI2": "大爱二台",
    "INDIGENOUSTV": "原住民电视",
    "TAIWANINDIGENOUSTV": "原住民电视",
    "PTS3": "公视3台",
    "CTIVARIETY": "中天综合",
    "BEAUTIFULLIFETV": "人间卫视",
    "民视新闻台": "民视新闻",
    "华视新闻台": "华视新闻",
    "中视新闻台": "中视新闻",
    "东森财经": "东森财经新闻",
    "TVBS欢乐台": "TVBS欢乐",
    "大爱1台": "大爱",
    "大爱2台": "大爱二台",
    # 港澳台英文台名（iptv-org 地区列表里的写法）
    "JADE": "翡翠台",
    "PHOENIXCHINESECHANNEL": "凤凰中文",
    "PHOENIXINFONEWSCHANNEL": "凤凰资讯",
    "TDMOUMUN": "澳视澳门",
    # 2026-12-04 港澳组配套别名（精品源与各源的叫法认回模板名）
    "TVB翡翠台": "翡翠台",
    "TVB明珠台": "明珠台", "TVBPEARL": "明珠台",
    "无线新闻": "无线新闻台", "TVB无线新闻": "无线新闻台", "TVBNEWS": "无线新闻台",
    "VIU6": "VIUTV6",
    "HOY資訊台": "HOY资讯台", "HOYINFOTAINMENT": "HOY资讯台",
    "港台電視31": "港台电视31", "RTHK31": "港台电视31", "RTHKTV31": "港台电视31",
    "港台電視32": "港台电视32", "RTHK32": "港台电视32", "RTHKTV32": "港台电视32",
    "有線新聞": "有线新闻",
    "凤凰中文台": "凤凰中文", "凤凰卫视中文台": "凤凰中文",
    "凤凰资讯台": "凤凰资讯", "凤凰卫视资讯台": "凤凰资讯",
    "凤凰香港台": "凤凰香港", "凤凰卫视香港台": "凤凰香港", "PHOENIXHONGKONGCHANNEL": "凤凰香港",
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
    # 2026-12-04 模板大扩容配套别名：同台异名/繁体写法认回模板名
    "CCTV1综合": "CCTV-1", "CCTV2财经": "CCTV-2", "CCTV3综艺": "CCTV-3",
    "CCTV4中文国际": "CCTV-4", "CCTV5体育": "CCTV-5", "CCTV6电影": "CCTV-6",
    "CCTV7国防军事": "CCTV-7", "CCTV8电视剧": "CCTV-8", "CCTV9纪录": "CCTV-9",
    "CCTV10科教": "CCTV-10", "CCTV11戏曲": "CCTV-11", "CCTV12社会与法": "CCTV-12",
    "CCTV13新闻": "CCTV-13", "CCTV14少儿": "CCTV-14", "CCTV15音乐": "CCTV-15",
    "CCTV16奥林匹克": "CCTV-16", "CCTV17农业农村": "CCTV-17",
    "浙江遂昌": "遂昌综合", "平湖民生": "平湖民生休闲", "青田电视": "青田综合",
    "缙云电视台": "缙云新闻综合", "上虞文化": "上虞文化影视", "绍兴影院": "绍兴文化影院",
    "新昌新聞綜合": "新昌新闻综合", "上虞經濟文化": "上虞文化影视",
    "淳安电视台": "淳安综合", "江山电视台": "江山综合", "柯桥新闻": "柯桥新闻综合",
    "徐州新聞綜合": "徐州新闻综合", "邢台": "邢台综合",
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
    if url in _RT_BLOCKED_URLS:
        return False
    if not url.startswith(("http://", "https://")):
        return False
    host = urllib.parse.urlparse(url).hostname or ""
    if ":" in host:
        return False
    if any(host == b or host.endswith("." + b) for b in _RT_BLOCKED_HOSTS):
        return False
    if _is_ip(host):
        return ipaddress.ip_address(host).version == 4
    return True


# ---------------------------------------------------------------- 测速与校验
def _fetch_playlist(url, timeout=TIMEOUT):
    """拉一个播放列表回来（最多 512KB）；不是列表返回 None，网络错误抛异常。
    返回 (文本, 跳转后的最终地址)——相对分片要按最终地址拼接。"""
    req = urllib.request.Request(_quote_url(url), headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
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


def measure(url, seg_deadline=SEGMENT_DEADLINE, min_bytes=65536, timeout=TIMEOUT):
    """实拉一个候选过三道关，返回 (状态, 速率MiB/s, 延迟s)。
    seg_deadline/min_bytes/timeout 是测速关的口径，台湾慢线复测时放宽用。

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
        with urllib.request.urlopen(req, timeout=timeout) as r:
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
                while total < TEST_BYTES_CAP and time.monotonic() - start < seg_deadline:
                    chunk = r.read(65536)
                    if not chunk:
                        break
                    total += len(chunk)
                elapsed = time.monotonic() - t0
                if total < min_bytes:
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
            got = _fetch_playlist(nested[0], timeout=timeout)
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
            segs[0], seg_deadline, TEST_BYTES_CAP, COMPARE_BYTES)
        if total < min_bytes:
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


# ---------------------------------------------------------------- 增量跑法
def _load_previous(index):
    """读上一版 result.txt，返回 {台名: [url...]}（已过黑名单门、已按模板名对齐）。"""
    try:
        with open(os.path.join(OUTDIR, "result.txt"), encoding="utf-8") as f:
            entries = parse_txt(f.read())
    except Exception:
        return {}
    prev = {}
    for raw_name, url in entries:
        hit = index.get(normalize(raw_name))
        if not hit or not usable_url(url):
            continue
        lst = prev.setdefault(hit[1], [])
        if url not in lst:
            lst.append(url)
    return prev


def _last_run_utc():
    """从上一版 stats.txt 读运行时刻(UTC)，读不到返回 None。"""
    try:
        with open(os.path.join(OUTDIR, "stats.txt"), encoding="utf-8") as f:
            for line in f:
                if line.startswith("运行时刻(UTC):"):
                    return datetime.datetime.fromisoformat(line.split(":", 1)[1].strip())
    except Exception:
        pass
    return None


def _decide_mode(index):
    """返回 (模式, 上一版保留线)。auto 规则：北京时间 5–11 点全量（早班洗牌）；
    上一版统计超过 20 小时、读不到时刻或没有上一版成品 → 全量；其余增量。"""
    prev = _load_previous(index)
    if RUN_MODE == "full":
        return "full", prev
    if RUN_MODE == "incremental":
        return ("incremental", prev) if prev else ("full", prev)
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bj_hour = (now_utc + datetime.timedelta(hours=8)).hour
    if 5 <= bj_hour < 11 or not prev:
        return "full", prev
    last = _last_run_utc()
    if last is None or (now_utc - last).total_seconds() > 20 * 3600:
        return "full", prev
    return "incremental", prev


def _main_incremental(template, index, prev, t_start):
    """增量跑法：上一版的线先复检，活着的保留；不够 3 条的台再回源池补新线。"""
    print(f"运行模式: 增量（上一版 {sum(len(v) for v in prev.values())} 条线待复检）", flush=True)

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

    def run_tests(jobs):
        results, rejects = {}, {}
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
        return results, rejects

    def tw_rescue(per_channel, results, rejects):
        tw_jobs = []
        for group, nm in template:
            if "台湾" not in group:
                continue
            for u in per_channel.get(nm, []):
                if u not in results and u not in rejects:
                    tw_jobs.append(u)
        tw_jobs = list(dict.fromkeys(tw_jobs))
        n = 0
        if tw_jobs:
            with ThreadPoolExecutor(max_workers=WORKERS) as ex:
                futs = {ex.submit(measure, u, SEGMENT_DEADLINE * 3, 65536, TIMEOUT * 2): u for u in tw_jobs}
                try:
                    for fut in as_completed(futs, timeout=300):
                        status, sp, la = fut.result()
                        u = futs[fut]
                        if status == "ok":
                            results[u] = (sp, la)
                            n += 1
                        elif status in ("fake", "stale"):
                            rejects[u] = status
                except TimeoutError:
                    print("台湾慢线复测超时，用已完成的结果", flush=True)
                for fut in futs:
                    fut.cancel()
        return n

    # 1) 复检上一版的线
    carried_jobs = {}
    for nm, urls in prev.items():
        for u in urls:
            carried_jobs.setdefault(u, []).append(nm)
    results, rejects = run_tests(carried_jobs)
    rescued = tw_rescue(prev, results, rejects)
    p1_pass = sum(1 for u in carried_jobs if u in results)
    n_speed_new = n_fake_new = n_stale_new = 0
    kept = {}
    for group, nm in template:
        good = []
        for u in prev.get(nm, []):
            if u in results:
                sp, la = results[u]
                good.append((u, sp, la))
        good.sort(key=lambda x: (-x[1], x[2]))
        kept[nm] = good[:KEEP_PER_CHANNEL]
    print(f"复检完成：{len(carried_jobs)} 条里通过 {p1_pass} 条", flush=True)

    # 2) 缺台补新：只为不够 3 条的台抓源找线
    needy = [nm for _, nm in template if len(kept.get(nm, [])) < KEEP_PER_CHANNEL]
    src_stats = []
    total_found = len(carried_jobs)
    total_tested = len(carried_jobs)
    new_tested = 0
    if needy:
        needy_set = set(needy)
        candidates = {}
        for src_name, src_url in SOURCES:
            try:
                entries = parse_list(fetch_text(src_url))
            except Exception as e:
                src_stats.append(f"{src_name}: 抓取失败 {e}")
                continue
            matched = 0
            for raw_name, url in entries:
                hit = index.get(normalize(raw_name))
                if not hit or hit[1] not in needy_set or not usable_url(url):
                    continue
                lst = candidates.setdefault(hit[1], [])
                if url not in lst:
                    lst.append(url)
                    matched += 1
            src_stats.append(f"{src_name}: 列表 {len(entries)} 条，缺台新候选 {matched} 条")
            print(src_stats[-1], flush=True)
        jobs = {}
        per_channel = {}
        for nm in needy:
            have = {x[0] for x in kept.get(nm, [])}
            urls = pick([u for u in candidates.get(nm, []) if u not in have])
            per_channel[nm] = urls
            total_found += len(candidates.get(nm, []))
            for u in urls:
                jobs.setdefault(u, []).append(nm)
        results2, rejects2 = run_tests(jobs)
        rescued += tw_rescue(per_channel, results2, rejects2)
        new_tested = len(jobs)
        total_tested += new_tested
        for nm in needy:
            good = list(kept.get(nm, []))
            for u in per_channel[nm]:
                if u in results2:
                    sp, la = results2[u]
                    good.append((u, sp, la))
                elif rejects2.get(u) == "fake":
                    n_fake_new += 1
                elif rejects2.get(u) == "stale":
                    n_stale_new += 1
                else:
                    n_speed_new += 1
            good.sort(key=lambda x: (-x[1], x[2]))
            kept[nm] = good[:KEEP_PER_CHANNEL]
    else:
        src_stats.append("没有缺台，本轮未抓源")

    # 2.5) 首轮复检没过的老线再测一次：中间隔了补新的几分钟，赶上网络抖动的
    # 冤杀多半能救回；假图/列表不推进是已实锤的假源，不给第二次机会。
    kept_urls = {x[0] for v in kept.values() for x in v}
    retest = [u for u in carried_jobs
              if u not in results and u not in rejects and u not in kept_urls]
    rescued_carry = 0
    if retest:
        results3, rejects3 = run_tests(retest)
        prev_retest = {nm: [u for u in urls if u in retest] for nm, urls in prev.items()}
        tw_rescue(prev_retest, results3, rejects3)
        rescued_carry = sum(1 for u in retest if u in results3)
        results.update(results3)
        rejects.update(rejects3)
        for group, nm in template:
            have = {x[0] for x in kept.get(nm, [])}
            add = [(u, results[u][0], results[u][1]) for u in prev.get(nm, [])
                   if u in results3 and u not in have]
            if add:
                good = list(kept.get(nm, [])) + add
                good.sort(key=lambda x: (-x[1], x[2]))
                kept[nm] = good[:KEEP_PER_CHANNEL]
        print(f"老线复测 {len(retest)} 条，救回 {rescued_carry} 条", flush=True)
    c_pass = sum(1 for u in carried_jobs if u in results)
    c_fake = sum(1 for u in carried_jobs if rejects.get(u) == "fake")
    c_stale = sum(1 for u in carried_jobs if rejects.get(u) == "stale")
    n_speed = (len(carried_jobs) - c_pass - c_fake - c_stale) + n_speed_new
    n_fake = c_fake + n_fake_new
    n_stale = c_stale + n_stale_new

    # 3) 手工保留地址并入（与全量同规则）
    stat_rows = []
    for group, nm in template:
        stat_rows.append(f"{nm}: 上一版 {len(prev.get(nm, []))} 条 → 现保留 {len(kept.get(nm, []))} 条")
    total_kept = sum(len(v) for v in kept.values())
    manual_total = 0
    for nm, u in MANUAL_KEEP:
        have = {x[0] for x in kept.get(nm, [])}
        if u not in have:
            kept.setdefault(nm, []).append((u, 0.0, 0.0))
            manual_total += 1
            total_kept += 1
    if manual_total:
        stat_rows.append(f"手工保留地址 {manual_total} 条（不经海外实测，以电视实测为准）")

    # 4) 输出（格式与全量完全一致）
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
        f"运行模式: 增量（上一版 {len(carried_jobs)} 条线复检，通过 {c_pass} 条（其中复测救回 {rescued_carry} 条）；补新实测 {new_tested} 条）",
        f"运行时刻(UTC): {datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')}",
        f"测速口径: 超时 {TIMEOUT:g} 秒 / 最低速率 {MIN_SPEED:g} MiB/s（0=不淘汰只排序） / 每台留 {KEEP_PER_CHANNEL} 条 / 每台最多测 {MAX_CANDIDATES} 条 / 假图与列表推进校验 开",
        "",
        "== 抓取源 ==",
        *src_stats,
        "",
        f"== 汇总 ==\n模板台数 {len(template)}，候选合计 {total_found}，实测 {total_tested}，最终保留 {total_kept} 条（{sum(1 for v in kept.values() if v)} 个台有可用源）；淘汰明细：测速 {n_speed}，假图 {n_fake}，列表不推进 {n_stale}",
        f"黑名单：内置 {len(BLOCKED_HOSTS) + len(HOME_BLOCKED_URLS)} 条 + blocklist.txt 追加 {_BLOCKLIST_FILE_COUNT[0]} 条",
        f"台湾慢线复活：{rescued} 条（首轮测速淘汰、放宽时限复测通过，排序垫底当备选）",
        "",
        "== 每台明细 ==",
        *stat_rows,
    ]
    with open(os.path.join(OUTDIR, "stats.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(stats) + "\n")
    print(stats[9], flush=True)
    print(f"完成（增量），用时 {elapsed:.0f} 秒", flush=True)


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

    # 0) 决定跑法：增量就走增量分支，全量照旧往下走
    run_mode, prev_lines = _decide_mode(index)
    if run_mode == "incremental":
        return _main_incremental(template, index, prev_lines, t_start)
    print("运行模式: 全量", flush=True)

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

    # 3.5) 台湾组慢线复活：首轮测速淘汰的台湾候选，用 3 倍时限复测一次。
    # 海外机房到台湾的路径又远又绕，测着慢不等于家里慢（家里是跨境短路径）；
    # 复测照样过假图/推进两关，只放宽测速时限。复活的线速率低、排序垫底，
    # 只当备选；家里到底能不能看，以电视实测为准。
    tw_jobs = []
    for group, nm in template:
        if "台湾" not in group:
            continue
        for u in per_channel[nm]:
            if u not in results and u not in rejects:
                tw_jobs.append(u)
    tw_jobs = list(dict.fromkeys(tw_jobs))
    rescued = 0
    if tw_jobs:
        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = {ex.submit(measure, u, SEGMENT_DEADLINE * 3, 65536, TIMEOUT * 2): u for u in tw_jobs}
            try:
                for fut in as_completed(futs, timeout=300):
                    status, sp, la = fut.result()
                    u = futs[fut]
                    if status == "ok":
                        results[u] = (sp, la)
                        rescued += 1
                    elif status in ("fake", "stale"):
                        rejects[u] = status
            except TimeoutError:
                print("台湾慢线复测超时，用已完成的结果", flush=True)
            for fut in futs:
                fut.cancel()
        print(f"台湾慢线复活 {rescued} 条", flush=True)

    # 3.8) 全量保底：上一版有的台这轮首测全军覆没的，把它上一版的老线再测一次
    # （第二次机会，中间隔了十几分钟，躲开一时的网络抖动），活着的并入待选。
    # 免得全量洗牌把增量攒下的台一轮冲掉；假图/不推进已实锤的不复测。
    floor_tested = 0
    if prev_lines:
        floor_jobs = {}
        for group, nm in template:
            if any(u in results for u in per_channel[nm]):
                continue
            for u in prev_lines.get(nm, []):
                if u not in results and u not in rejects:
                    floor_jobs.setdefault(u, []).append(nm)
        if floor_jobs:
            floor_tested = len(floor_jobs)
            with ThreadPoolExecutor(max_workers=WORKERS) as ex:
                futs = {ex.submit(measure, u): u for u in floor_jobs}
                try:
                    for fut in as_completed(futs, timeout=GLOBAL_DEADLINE):
                        status, sp, la = fut.result()
                        u = futs[fut]
                        if status == "ok":
                            results[u] = (sp, la)
                        elif status in ("fake", "stale"):
                            rejects[u] = status
                except TimeoutError:
                    print("保底复检超时，用已完成的结果", flush=True)
                for fut in futs:
                    fut.cancel()
            for u, nms in floor_jobs.items():
                if u in results:
                    for nm in nms:
                        if u not in per_channel[nm]:
                            per_channel[nm].append(u)
            print(f"全量保底复检 {floor_tested} 条老线", flush=True)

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

    # 4.5) 手工保留地址：不经实测直接并入（去重），以电视实测为准
    manual_total = 0
    for nm, u in MANUAL_KEEP:
        have = {x[0] for x in kept.get(nm, [])}
        if u not in have:
            kept.setdefault(nm, []).append((u, 0.0, 0.0))
            manual_total += 1
            total_kept += 1
    if manual_total:
        stat_rows.append(f"手工保留地址 {manual_total} 条（不经海外实测，以电视实测为准）")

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
        "运行模式: 全量",
        f"运行时刻(UTC): {datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')}",
        f"测速口径: 超时 {TIMEOUT:g} 秒 / 最低速率 {MIN_SPEED:g} MiB/s（0=不淘汰只排序） / 每台留 {KEEP_PER_CHANNEL} 条 / 每台最多测 {MAX_CANDIDATES} 条 / 假图与列表推进校验 开",
        "",
        "== 抓取源 ==",
        *src_stats,
        "",
        f"== 汇总 ==\n模板台数 {len(template)}，候选合计 {total_found}，实测 {total_tested}，最终保留 {total_kept} 条（{sum(1 for v in kept.values() if v)} 个台有可用源）；淘汰明细：测速 {total_speed}，假图 {total_fake}，列表不推进 {total_stale}",
        f"黑名单：内置 {len(BLOCKED_HOSTS) + len(HOME_BLOCKED_URLS)} 条 + blocklist.txt 追加 {_BLOCKLIST_FILE_COUNT[0]} 条",
        f"台湾慢线复活：{rescued} 条（首轮测速淘汰、放宽时限复测通过，排序垫底当备选）",
        f"全量保底复检：{floor_tested} 条（首轮全军覆没的老台，上一版老线的第二次机会）",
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
