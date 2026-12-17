# -*- coding: utf-8 -*-
# Copyright (c) 2026 TVBox Aggregator 作者. All rights reserved.
# 源码可见 · 非开源：禁止商业使用与二次分发，详见仓库根目录 LICENSE。
"""站点类型分类器（规则词典版，不依赖模型）

目的：聚合前把「音乐 / 电台 / 戏曲 / 听书 / 网盘 / 平台合集 / 磁力 / AI /
工具页 / 电影 / 剧集 / 综艺 / 动漫 / 纪录片 / 短剧 / 体育 / 4K」分清楚，
用户在设置里勾「保留哪些类型」，只把勾上的类型输出。

判定优先级（按用户说的「名义上的意思」）：
  1. 用户手动归类（data/sitetypes.json，面板上点出来的，最高优先）
  2. 站名关键词（词典，见 _RULES）
  3. spider api（csp_xxx 已知映射）
  4. 体检抓到的分类名（classes）—— 只在前三条都判不出时兜底
  5. 都不命中 → unknown（未分类）
"""

import json
import os
import re

# (id, 中文名, 默认是否勾选)
TYPES = [
    ("movie",       "电影",      True),
    ("series",      "剧集",      True),
    ("variety",     "综艺",      True),
    ("anime",       "动漫",      True),
    ("doc",         "纪录片",    True),
    ("short",       "短剧",      True),
    ("sports",      "体育",      True),
    ("uhd",         "4K/蓝光",   True),
    ("music",       "音乐",      False),
    ("audiobook",   "听书",      False),
    ("opera",       "戏曲",      False),
    ("radio",       "电台",      False),
    ("collection",  "平台合集",  False),
    ("pan",         "网盘",      False),
    ("magnet",      "磁力下载",  False),
    ("ai",          "AI",        False),
    ("tool",        "工具/占位", False),
    ("unknown",     "未分类",    True),   # 默认保留：规则没覆盖到的先别杀，面板里能看到并归类
]
LABELS = {t[0]: t[1] for t in TYPES}
ALL_IDS = tuple(t[0] for t in TYPES)
DEFAULT_KEEP = ",".join(t[0] for t in TYPES if t[2])


def label(tid):
    return LABELS.get(tid or "", tid or "")


def parse_keep(value):
    """设置里的 keep_types（逗号串）→ set；空/非法回落默认"""
    if isinstance(value, (list, tuple, set)):
        ids = [str(x).strip() for x in value if str(x).strip() in LABELS]
        return set(ids) or set(DEFAULT_KEEP.split(","))
    txt = str(value or "").strip()
    if not txt:
        return set(DEFAULT_KEEP.split(","))
    ids = [x.strip() for x in txt.split(",") if x.strip() in LABELS]
    return set(ids) or set(DEFAULT_KEEP.split(","))


# 顺序 = 优先级（越具体越靠前）
_RULES = [
    ("tool", re.compile(
        r"(弹幕设置|网盘配置|配置中心|配置管理|本地文件|首页占位|占位|功能设置|应用中心"
        r"|商店|壁纸|工具箱|软件园)")),
    ("magnet", re.compile(
        r"(磁力|种子搜索|种子下载|bt下载|磁搜)", re.I)),
    ("pan", re.compile(
        r"(网盘|云盘|夸克|阿里云盘|百度云|天翼云|移动云盘|115网盘|uc网盘)", re.I)),
    ("audiobook", re.compile(
        r"(听书|有声|评书|广播剧|有声书)")),
    ("opera", re.compile(
        r"(戏曲|京剧|越剧|豫剧|黄梅|评剧|昆曲|秦腔|粤剧|婺剧|潮剧|曲剧|花鼓戏)")),
    ("radio", re.compile(
        r"(电台|广播|收音机|(?<![a-z])fm(?![a-z]))", re.I)),
    ("music", re.compile(
        r"(音乐|歌曲|歌单|演唱会|音乐节|无损|(?<![a-z])mv(?![a-z]))", re.I)),
    ("ai", re.compile(
        r"(aigc|人工智能|(?<![a-z])ai(?![a-z]))", re.I)),
    ("collection", re.compile(
        r"(合集|哔哩|哔哔|b站|bilibili|优酷|爱奇艺|腾讯视频|芒果|奈飞|netflix|抖音|快手)", re.I)),
    ("anime", re.compile(
        r"(动漫|动画|番剧|国漫|日漫|二次元|漫画|acg)", re.I)),
    ("short", re.compile(
        r"(短剧|微短剧)")),
    ("sports", re.compile(
        r"(体育|足球|篮球|nba|英超|西甲|中超|cba|赛事|奥运|网球|(?<![a-z])f1(?![a-z]))", re.I)),
    ("doc", re.compile(
        r"(纪录|纪实|探索|发现之旅|国家地理|bbc)")),
    ("variety", re.compile(
        r"(综艺|真人秀|脱口秀|选秀)")),
    ("uhd", re.compile(
        r"(4k|2160|蓝光|原盘|uhd|hdr|8k|杜比|高码|超高清)", re.I)),
    ("movie", re.compile(
        r"(电影|影院|影城)")),
    ("series", re.compile(
        r"(剧集|电视剧|连续剧|追剧|美剧|韩剧|日剧|港剧|泰剧|国产剧|海外剧|剧场)")),
]

# spider api（小写）→ 类型：名字没命中时用
API_TYPES = {
    "csp_tingbook": "audiobook",
    "csp_aaconfigamns": "tool",
    "csp_configcenter": "tool",
    "csp_localfile": "tool",
    "csp_tgyunpanlocal": "tool",
    "csp_panuc": "pan",
    "csp_panquark": "pan",
    "csp_panbaidu": "pan",
    "csp_panali": "pan",
    "csp_panmarket": "pan",
    "csp_网盘集合": "pan",
    "csp_biliguard": "collection",
}

# 分类名（CMS 体检抓到的 type_name）关键词 → 类型，只在前三档都判不出时兜底
_CLASS_KEYS = (
    ("动漫", "anime"), ("动画", "anime"), ("番剧", "anime"),
    ("短剧", "short"), ("微短剧", "short"),
    ("纪录", "doc"), ("纪实", "doc"),
    ("综艺", "variety"), ("真人秀", "variety"),
    ("体育", "sports"), ("足球", "sports"), ("篮球", "sports"),
    ("戏曲", "opera"), ("京剧", "opera"),
    ("听书", "audiobook"), ("有声", "audiobook"),
    ("电台", "radio"), ("广播", "radio"),
    ("音乐", "music"), ("歌曲", "music"),
    ("4k", "uhd"), ("4K", "uhd"), ("蓝光", "uhd"),
    ("电影", "movie"), ("影院", "movie"),
    ("电视剧", "series"), ("连续剧", "series"), ("剧集", "series"),
)


def _name_type(name):
    nm = str(name or "")
    if not nm:
        return None
    for tid, rx in _RULES:
        if rx.search(nm):
            return tid
    return None


def _api_type(api):
    a = str(api or "").strip().lower()
    if not a:
        return None
    if a in API_TYPES:
        return API_TYPES[a]
    # 有的站点 api 会带参数/前缀，取最后一段再比一次
    tail = a.rsplit("/", 1)[-1].split("?")[0]
    return API_TYPES.get(tail)


def _class_type(classes):
    if not classes:
        return None
    cnt = {}
    for c in classes:
        cn = c.get("type_name") if isinstance(c, dict) else str(c or "")
        if not cn:
            continue
        for k, tid in _CLASS_KEYS:
            if k in cn:
                cnt[tid] = cnt.get(tid, 0) + 1
                break
    if not cnt:
        return None
    return max(cnt.items(), key=lambda kv: kv[1])[0]


def classify(name, api="", classes=None, override=None):
    """给一个站点定类型，返回类型 id"""
    if override and override in LABELS:
        return override
    t = _name_type(name)
    if t:
        return t
    t = _api_type(api)
    if t:
        return t
    t = _class_type(classes)
    if t:
        return t
    return "unknown"


# ---------------------------------------------------------------- 用户归类（持久化）

def _path(data_dir):
    return os.path.join(data_dir, "sitetypes.json")


def load_overrides(data_dir):
    """返回 {site_key 或 api: type_id}"""
    try:
        with open(_path(data_dir), encoding="utf-8") as f:
            doc = json.load(f)
        ov = doc.get("overrides") if isinstance(doc, dict) else None
        return {str(k): str(v) for k, v in (ov or {}).items() if v in LABELS}
    except Exception:
        return {}


def save_overrides(data_dir, ov):
    tmp = _path(data_dir) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"updated": __import__("time").strftime("%Y-%m-%d %H:%M:%S"),
                   "overrides": ov}, f, ensure_ascii=False, indent=1)
    os.replace(tmp, _path(data_dir))


def type_of(site, overrides=None):
    """给聚合输出里的站点（有 key/name/api）定类型"""
    ov = overrides or {}
    key = str(site.get("key") or "")
    api = str(site.get("api") or "")
    hit = ov.get(key) or ov.get(api)
    return classify(site.get("name") or "", api, site.get("classes"), hit)
