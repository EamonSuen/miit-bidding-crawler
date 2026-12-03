"""金额、日期、税率、运营商归属与省份等字段标准化工具。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import re

PROVINCES: tuple[str, ...] = (
    "北京",
    "天津",
    "上海",
    "重庆",
    "河北",
    "山西",
    "辽宁",
    "吉林",
    "黑龙江",
    "江苏",
    "浙江",
    "安徽",
    "福建",
    "江西",
    "山东",
    "河南",
    "湖北",
    "湖南",
    "广东",
    "海南",
    "四川",
    "贵州",
    "云南",
    "陕西",
    "甘肃",
    "青海",
    "内蒙古",
    "广西",
    "西藏",
    "宁夏",
    "新疆",
)

CITY_TO_PROVINCE: dict[str, str] = {
    "广州": "广东",
    "深圳": "广东",
    "东莞": "广东",
    "佛山": "广东",
    "惠州": "广东",
    "珠海": "广东",
    "南京": "江苏",
    "苏州": "江苏",
    "无锡": "江苏",
    "杭州": "浙江",
    "宁波": "浙江",
    "温州": "浙江",
    "福州": "福建",
    "厦门": "福建",
    "泉州": "福建",
    "济南": "山东",
    "青岛": "山东",
    "成都": "四川",
    "武汉": "湖北",
    "长沙": "湖南",
    "郑州": "河南",
    "西安": "陕西",
    "合肥": "安徽",
    "南昌": "江西",
    "沈阳": "辽宁",
    "大连": "辽宁",
    "长春": "吉林",
    "哈尔滨": "黑龙江",
    "石家庄": "河北",
    "太原": "山西",
    "呼和浩特": "内蒙古",
    "南宁": "广西",
    "昆明": "云南",
    "贵阳": "贵州",
    "兰州": "甘肃",
    "西宁": "青海",
    "银川": "宁夏",
    "乌鲁木齐": "新疆",
    "拉萨": "西藏",
    "海口": "海南",
    "三亚": "海南",
}

OPERATOR_RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("中国移动", ("中国移动", "中移", "移动通信集团", "移动公司", "咪咕", "移动在线", "移动设计院", "移动终端", "移动物联网", "省移动", "北京移动", "上海移动", "广东移动", "江苏移动", "浙江移动", "山东移动", "河南移动", "四川移动", "湖北移动", "湖南移动", "河北移动", "福建移动", "安徽移动", "陕西移动", "辽宁移动", "山西移动", "江西移动", "广西移动", "云南移动", "贵州移动", "甘肃移动", "海南移动", "吉林移动", "黑龙江移动", "内蒙古移动", "新疆移动", "宁夏移动", "青海移动", "西藏移动", "重庆移动", "天津移动")),
    ("中国联通", ("中国联通", "中国联合网络通信", "联通公司", "联通分公司", "联通沃", "联通数科", "联通智网", "联通在线", "联通研究院", "联通支付", "联通华盛", "联通航美")),
    ("中国电信", ("中国电信", "中电信", "电信集团", "电信股份", "电信分公司", "天翼", "深圳电信", "上海电信", "北京电信", "广东电信", "江苏电信", "浙江电信", "四川电信", "中通服")),
    ("中国铁塔", ("中国铁塔", "铁塔股份", "铁塔公司", "铁塔智联", "铁塔能源", "铁塔分公司", "北京铁塔", "天津铁塔", "上海铁塔", "广东铁塔", "江苏铁塔", "浙江铁塔", "山东铁塔", "河南铁塔", "四川铁塔")),
    ("中国广电", ("中国广电", "广电网络", "广播电视网络", "中广电")),
)

CHINESE_NUM_MAP: dict[str, int] = {
    "一": 1,
    "二": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
    "十": 10,
}

MONEY_RE = re.compile(
    r"(?:人民币|RMB|￥|¥)?\s*"
    r"((?:[0-9]{1,3}(?:[,，][0-9]{3})+|[0-9]+)(?:\.[0-9]+)?)"
    r"\s*(亿元|亿|万元|万|千元|元)"
)

DATE_RE = re.compile(
    r"(20[0-3][0-9])\s*[年/\-.]\s*([01]?[0-9])\s*[月/\-.]\s*([0-3]?[0-9])\s*日?"
)

DATETIME_RE = re.compile(
    r"(20[0-3][0-9])\s*[年/\-.]\s*([01]?[0-9])\s*[月/\-.]\s*([0-3]?[0-9])\s*日?"
    r"(?:\s*([0-2]?[0-9])\s*[:：时]\s*([0-5]?[0-9])(?:\s*[:：分]\s*([0-5]?[0-9]))?)?"
)

PERCENT_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*[%％]")


def clean_text(text: str | None) -> str:
    """清理不可见空格、全角空格与多余空白。"""
    if not text:
        return ""
    s = text.replace("\u00a0", " ").replace("\u3000", " ").replace("\ufeff", "")
    s = re.sub(r"[ \t\r]+", " ", s)
    return s.strip()


def parse_money_to_yuan(text: str | None) -> tuple[float | None, str]:
    """从文本中解析首个金额并统一折算为人民币元，返回 (金额_元, 原始片段)。"""
    if not text:
        return None, ""
    cleaned = clean_text(text)
    m = MONEY_RE.search(cleaned)
    if not m:
        return None, ""
    num_str = m.group(1).replace(",", "").replace("，", "")
    unit = m.group(2)
    try:
        val = float(num_str)
    except ValueError:
        return None, m.group(0).strip()

    multiplier = 1.0
    if unit in ("万元", "万"):
        multiplier = 10_000.0
    elif unit in ("亿元", "亿"):
        multiplier = 100_000_000.0
    elif unit == "千元":
        multiplier = 1_000.0

    return round(val * multiplier, 2), m.group(0).strip()


def normalize_date(text: str | None) -> str:
    """将中文、斜杠或毫秒时间戳日期标准化为 YYYY-MM-DD。"""
    if not text:
        return ""
    cleaned = clean_text(text)
    if cleaned.isdigit() and len(cleaned) in (10, 13):
        ts = int(cleaned) / (1000.0 if len(cleaned) == 13 else 1.0)
        try:
            dt = datetime.fromtimestamp(ts, tz=timezone(timedelta(hours=8)))
            if dt.year < 1990:
                return ""
            return dt.strftime("%Y-%m-%d")
        except (OverflowError, OSError, ValueError):
            return ""
    m = DATE_RE.search(cleaned)
    if not m:
        return ""
    year, month, day = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if not (1 <= month <= 12 and 1 <= day <= 31):
        return ""
    return f"{year:04d}-{month:02d}-{day:02d}"


def normalize_datetime(text: str | None) -> str:
    """将日期或日期时间标准化为 YYYY-MM-DD 或 YYYY-MM-DD HH:MM。"""
    if not text:
        return ""
    m = DATETIME_RE.search(clean_text(text))
    if not m:
        return ""
    year, month, day = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if not (1 <= month <= 12 and 1 <= day <= 31):
        return ""
    date_part = f"{year:04d}-{month:02d}-{day:02d}"
    if m.group(4) is not None and m.group(5) is not None:
        hour, minute = int(m.group(4)), int(m.group(5))
        if 0 <= hour <= 23 and 0 <= minute <= 59:
            return f"{date_part} {hour:02d}:{minute:02d}"
    return date_part


def parse_date_range(text: str | None) -> tuple[str, str]:
    """解析类似 '2026年12月1日至2026年12月4日' 的日期区间。"""
    if not text:
        return "", ""
    matches = list(DATE_RE.finditer(clean_text(text)))
    if not matches:
        return "", ""
    start = normalize_date(matches[0].group(0))
    end = normalize_date(matches[1].group(0)) if len(matches) >= 2 else ""
    return start, end


def parse_percentage(text: str | None) -> str:
    if not text:
        return ""
    m = PERCENT_RE.search(clean_text(text))
    return f"{m.group(1)}%" if m else ""


def parse_chinese_rank(token: str) -> int | None:
    s = clean_text(token)
    if s.isdigit():
        return int(s)
    if s in CHINESE_NUM_MAP:
        return CHINESE_NUM_MAP[s]
    if s.startswith("十") and len(s) == 2 and s[1] in CHINESE_NUM_MAP:
        return 10 + CHINESE_NUM_MAP[s[1]]
    return None


def detect_operator_group(*texts: str) -> str:
    """识别公告所属通信运营商集团。"""
    combined = " ".join(clean_text(t) for t in texts if t)
    for group, keywords in OPERATOR_RULES:
        if any(kw in combined for kw in keywords):
            return group
    return "其他"


def detect_province(*texts: str) -> str:
    """从标题、招标人或正文前段推断所属省级行政区。"""
    for text in texts:
        cleaned = clean_text(text)
        if not cleaned:
            continue
        for prov in PROVINCES:
            if prov in cleaned:
                return prov
        for city, prov in CITY_TO_PROVINCE.items():
            if city in cleaned:
                return prov
    return ""
