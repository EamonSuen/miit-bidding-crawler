"""基于 yescallop/areacodes (GB/T 2260, 1981-2025) 的高精度行政区划解析引擎。

核心设计原则：
1. 严格区分证据来源优先级：标题/项目名/招标人 > 行政监督部门 > 正文“建设/实施/交货地点” > 正文首段；
   绝不扫描中标候选人、招标代理机构或投标人联系方式段落，防止把供应商总部误判为项目地区。
2. 三级联动与重名消歧：同时索引全国 34 省级、544 地级（含历史）与 6,246 县级（含历史）行政区划；
   县级简称仅在已有上级省/市约束或紧跟明确地理锚点（如“分公司/电信/移动/联通/铁塔”）时才匹配，
   杜绝“新建项目→新建区”“公安监控→公安县”“海南移动→青海海南州”等常见误匹配。
3. 历史区划自动映射现行国标码：对于 2014~2025 历史公告中的撤县设区/更名区划（如吴江市→吴江区、
   莱芜市→济南市莱芜区、崇文区→东城区），自动沿 `新代码` 链路追溯至现行有效 6 位 GB/T 2260 代码。
4. 明确识别全国/集团总部集采项目（region_level='集团/全国'），避免误归北京或留空混淆。
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from .normalizers import clean_text

MUNICIPALITIES: frozenset[str] = frozenset({"北京市", "天津市", "上海市", "重庆市"})

# 去掉后缀后易与省名、普通汉语词冲突的地级简称（必须带后缀或在强锚点下匹配）
AMBIGUOUS_PREF_SHORTS: frozenset[str] = frozenset(
    {
        "海南",  # 青海海南藏族自治州 vs 海南省
        "吉林",  # 吉林市 vs 吉林省
        "朝阳",  # 辽宁朝阳市 vs 北京/长春朝阳区
        "中山",  # 避免“中山大学/中山路”误匹配，仅在带“市/分公司”时匹配
        "北海",  # 避免“北海公园”等误匹配，仅在带“市/分公司”或广西上下文匹配
    }
)

AMBIGUOUS_COUNTY_SHORTS: frozenset[str] = frozenset(
    {
        "新建", "创新", "和平", "光明", "新华", "长安", "朝阳", "友好", "红星",
        "前进", "向阳", "新兴", "安全", "公安", "大方", "永安", "合作", "中心",
        "城区", "郊区", "矿区", "新区", "高新", "经济", "开发", "东方", "南山",
        "北山", "东山", "西山", "金山", "银山", "青山", "红旗", "铁西", "铁东",
        "桥东", "桥西", "路南", "路北", "城关", "城中", "城东", "城西", "城南",
        "城北", "东区", "西区", "南区", "北区", "中区", "郊外", "海港", "港口",
        "站前", "高坪", "平山", "中山", "江北", "江南", "江东", "江岸", "江汉",
        "长宁", "永定", "永兴", "永和", "永丰", "永平", "永康", "永新", "永福",
        "丰台", "通州", "顺义", "大兴", "昌平", "海淀", "西城", "东城", "建华",
        "建安", "建平", "建昌", "建宁", "建阳", "建水", "建始", "建德", "建湖",
        "正定", "定兴", "定远", "定安", "定陶", "定边", "定西", "安平", "安宁",
        "安康", "安定", "安化", "安仁", "安义", "安远", "安福", "安吉", "安溪",
        "安丘", "安国", "安新", "安次", "安居", "安岳", "安县", "安龙", "安图",
        "清河", "清远", "清新", "清流", "清徐", "清丰", "清涧", "清原", "清镇",
        "大同", "大安", "大通", "大宁", "大田", "大新", "大化", "大足", "大邑",
        "大英", "大关", "大姚", "大悟", "大冶", "大丰", "大余", "大名", "大城",
        "大厂", "大荔", "大竹", "天宁", "天长", "天台", "天全", "天等", "天柱",
        "天镇", "天祝", "天山", "天河", "天心", "天桥", "天元", "天涯", "天水",
        "开阳", "开江", "开化", "开平", "开远", "开原", "开鲁", "开县", "开封",
        "开发", "开放", "临海", "东海", "南海", "西海", "北海", "中海", "连山",
        "连南", "连平", "连城", "连江", "连云", "灵山", "灵台", "灵丘", "灵璧",
        "灵石", "灵寿", "灵川", "灵武", "灵宝", "龙华", "龙岗", "龙泉", "龙游",
        "龙海", "龙门", "龙川", "龙南", "龙山", "龙井", "龙安", "龙亭", "龙湖",
        "龙凤", "龙沙", "龙潭", "龙马", "龙里", "龙陵", "龙州", "龙胜", "龙口",
        "龙港", "新安", "新宁", "新化", "新田", "新邵", "新晃", "新干", "新平",
        "新野", "新蔡", "新密", "新郑", "新县", "新绛", "新泰", "新河", "新乐",
        "新民", "新宾", "新巴", "新源", "新和", "新龙", "新津", "新都", "新罗",
        "新会", "新兴", "新丰", "新洲", "新荣", "新抚", "新邱", "新浦", "新北",
        "新吴", "新市区", "河南", "海南", "河北", "江南", "江北", "淮北", "淮南",
        "山东", "山西", "陕西", "湖北", "湖南", "广东", "广西", "四川", "云南",
        "贵州", "甘肃", "青海", "宁夏", "新疆", "西藏", "吉林", "辽宁", "龙江",
        "工业", "科技", "信息", "网络", "通信", "数据", "服务", "智能", "智慧",
        "工程", "建设", "运营", "维护", "采购", "设备", "系统", "平台", "综合",
        "基础", "电力", "能源", "交通", "铁路", "公路", "航空", "机场", "高铁",
    }
)

# 特殊经济新区 / 常用片区简称 -> (province_code, city_code, county_code)
SPECIAL_ZONES: tuple[tuple[str, tuple[str, str, str]], ...] = (
    ("临港新片区", ("310000", "310000", "310115")),
    ("临港信息园区", ("310000", "310000", "310115")),
    ("上海临港", ("310000", "310000", "310115")),
    ("临港算力", ("310000", "310000", "310115")),
    ("吉视传媒", ("220000", "", "")),
    ("雄安新区", ("130000", "130600", "")),
    ("雄安", ("130000", "130600", "")),
    ("横琴粤澳深度合作区", ("440000", "440400", "440402")),
    ("横琴", ("440000", "440400", "440402")),
    ("前海", ("440000", "440300", "440305")),
    ("亦庄", ("110000", "110000", "110115")),
    ("中关村", ("110000", "110000", "110108")),
    ("天府新区", ("510000", "510100", "510116")),
    ("两江新区", ("500000", "500000", "500112")),
    ("赣江新区", ("360000", "360100", "")),
    ("贵安新区", ("520000", "520100", "")),
    ("西咸新区", ("610000", "610100", "")),
    ("滇中新区", ("530000", "530100", "")),
    ("粤北", ("440000", "", "")),
    ("粤东", ("440000", "", "")),
    ("粤西", ("440000", "", "")),
    ("珠三角", ("440000", "", "")),
    ("粤港澳", ("440000", "", "")),
    ("苏南", ("320000", "", "")),
    ("苏北", ("320000", "", "")),
    ("苏中", ("320000", "", "")),
    ("川西", ("510000", "", "")),
    ("川南", ("510000", "", "")),
    ("川北", ("510000", "", "")),
    ("川东", ("510000", "", "")),
    ("皖北", ("340000", "", "")),
    ("皖南", ("340000", "", "")),
    ("皖中", ("340000", "", "")),
    ("闽南", ("350000", "", "")),
    ("闽北", ("350000", "", "")),
    ("闽东", ("350000", "", "")),
    ("闽西", ("350000", "", "")),
    ("浙北", ("330000", "", "")),
    ("浙南", ("330000", "", "")),
    ("浙东", ("330000", "", "")),
    ("浙西", ("330000", "", "")),
    ("鲁中", ("370000", "", "")),
    ("鲁南", ("370000", "", "")),
    ("鲁西", ("370000", "", "")),
    ("胶东", ("370000", "", "")),
    ("陕北", ("610000", "", "")),
    ("陕南", ("610000", "", "")),
    ("关中", ("610000", "", "")),
)

# 明确的集团总部 / 专业子公司名称（若标题和招标地点未出现具体省市，则判为“集团/全国”）
NATIONAL_HQ_KEYWORDS: tuple[str, ...] = (
    "中国移动通信有限公司",
    "中国移动通信集团有限公司",
    "中国移动通信集团财务",
    "中国移动通信集团设计院",
    "中国移动研究院",
    "中移动信息技术有限公司",
    "中移信息技术有限公司",
    "中移九天",
    "中移物联网",
    "中移互联网",
    "中移在线",
    "中移铁通有限公司",
    "中移建设有限公司",
    "中移系统集成",
    "咪咕视讯",
    "咪咕文化",
    "咪咕音乐",
    "咪咕数媒",
    "中国联合网络通信有限公司",
    "中国联合网络通信集团有限公司",
    "联通算网运营事业群",
    "联通数字科技有限公司",
    "联通数科",
    "联通物联网",
    "联通在线",
    "联通沃悦读",
    "联通智网",
    "联通华盛",
    "中国电信集团有限公司",
    "中国电信股份有限公司",
    "数据发展中心",
    "天翼云",
    "天翼数字生活",
    "中国铁塔股份有限公司",
    "铁塔智联技术有限公司",
    "铁塔能源有限公司",
    "中国广播电视网络集团有限公司",
    "中国广电网络股份有限公司",
    "中广电移动",
    "中国广电",
    "中信数字科技",
    "中信数科",
    "总部集中采购",
    "集团级集中采购",
    "一级集中采购",
    "全国集中采购",
)

# 用于提取正文中明确的项目建设/实施/交货地点行
BODY_LOCATION_RE = re.compile(
    r"(?:建设地点|项目地点|工程地点|实施地点|交货地点|服务地点|项目所在地|项目实施区域|覆盖区域|施工地点)"
    r"\s*[：:]\s*([^\n。；;]{2,80})"
)

ETHNIC_AUTO_PREF_RE = re.compile(
    r"(?:(?:汉|满|回|藏|维吾尔|苗|彝|壮|布依|朝鲜|侗|瑶|白|土家|哈尼|哈萨克|傣|黎|傈僳|佤|畲|"
    r"高山|拉祜|水|东乡|纳西|景颇|柯尔克孜|土|达斡尔|仫佬|羌|布朗|撒拉|毛南|仡佬|锡伯|阿昌|"
    r"普米|塔吉克|怒|乌孜别克|俄罗斯|鄂温克|德昂|保安|裕固|京|塔塔尔|独龙|鄂伦春|赫哲|门巴|"
    r"珞巴|基诺)+族)+自治州$"
)

ETHNIC_AUTO_COUNTY_RE = re.compile(
    r"(?:(?:汉|满|回|藏|维吾尔|苗|彝|壮|布依|朝鲜|侗|瑶|白|土家|哈尼|哈萨克|傣|黎|傈僳|佤|畲|"
    r"高山|拉祜|水|东乡|纳西|景颇|柯尔克孜|土|达斡尔|仫佬|羌|布朗|撒拉|毛南|仡佬|锡伯|阿昌|"
    r"普米|塔吉克|怒|乌孜别克|俄罗斯|鄂温克|德昂|保安|裕固|京|塔塔尔|独龙|鄂伦春|赫哲|门巴|"
    r"珞巴|基诺)+族)+自治(?:县|旗)$"
)


@dataclass(frozen=True)
class AreaEntry:
    code: str
    province_name: str
    city_name: str  # 直辖市或省直辖县时原始为 "直辖"
    name: str
    level: str  # 省级 | 地级 | 县级
    status: str  # 在用 | 弃用 | 变更
    end_year: int = 9999
    new_codes: tuple[str, ...] = ()


@dataclass(frozen=True)
class ResolvedRegion:
    province: str = ""
    province_code: str = ""
    city: str = ""
    city_code: str = ""
    county: str = ""
    county_code: str = ""
    adcode: str = ""
    region_level: str = "未知"  # 县级 | 地级 | 省级 | 集团/全国 | 未知
    match_source: str = ""


def _parse_new_codes(raw: str) -> tuple[str, ...]:
    if not raw or not raw.strip():
        return ()
    codes: list[str] = []
    for part in raw.split(";"):
        token = re.sub(r"\[[^\]]*\]", "", part).strip()
        if re.fullmatch(r"\d{6}", token):
            codes.append(token)
    return tuple(codes)


def _strip_province_suffix(name: str) -> str:
    return re.sub(
        r"(?:壮族自治区|回族自治区|维吾尔自治区|自治区|特别行政区|省|市)$",
        "",
        name,
    )


def _prefecture_aliases(name: str) -> list[str]:
    """返回地级行政区的安全别名列表（含全称与受控简称）。"""
    aliases: list[str] = [name]
    if ETHNIC_AUTO_PREF_RE.search(name):
        root = ETHNIC_AUTO_PREF_RE.sub("", name)
        if len(root) >= 2:
            aliases.append(f"{root}州")
            if root not in AMBIGUOUS_PREF_SHORTS:
                aliases.append(root)
    elif name.endswith("市") and len(name) >= 3:
        root = name[:-1]
        if len(root) >= 2 and root not in AMBIGUOUS_PREF_SHORTS:
            aliases.append(root)
    elif name.endswith("地区") and len(name) >= 4:
        root = name[:-2]
        if len(root) >= 2 and root not in AMBIGUOUS_PREF_SHORTS:
            aliases.append(root)
    elif name.endswith("盟") and len(name) >= 3:
        root = name[:-1]
        if len(root) >= 2 and root not in AMBIGUOUS_PREF_SHORTS:
            aliases.append(root)
    return list(dict.fromkeys(aliases))


def _county_short_alias(name: str) -> str:
    """提取县级行政区的去后缀短名（仅用于强上下文约束匹配）。"""
    if ETHNIC_AUTO_COUNTY_RE.search(name):
        root = ETHNIC_AUTO_COUNTY_RE.sub("", name)
    elif name.endswith(("自治县", "自治旗", "林区", "特区", "新区")):
        root = re.sub(r"(?:自治县|自治旗|林区|特区|新区)$", "", name)
    elif name.endswith(("市", "区", "县", "旗")) and len(name) >= 3:
        root = name[:-1]
    else:
        return ""
    if len(root) < 2 or root in AMBIGUOUS_COUNTY_SHORTS:
        return ""
    return root


class RegionResolver:
    """基于 yescallop/areacodes 完整 GB/T 2260 表的省/市/县三级高精度解析器。"""

    def __init__(self, csv_path: Path | None = None) -> None:
        self.csv_path = csv_path or (
            Path(__file__).resolve().parents[1] / "data" / "areacodes_result.csv"
        )
        self.by_code: dict[str, AreaEntry] = {}
        self.province_by_name: dict[str, AreaEntry] = {}
        self.city_by_prov_and_name: dict[tuple[str, str], AreaEntry] = {}

        # 名称索引：alias -> list[AreaEntry]（优先在用记录）
        self.prov_index: dict[str, AreaEntry] = {}
        self.pref_full_index: dict[str, list[AreaEntry]] = {}
        self.pref_short_index: dict[str, list[AreaEntry]] = {}
        self.county_full_index: dict[str, list[AreaEntry]] = {}
        self.county_short_index: dict[str, list[AreaEntry]] = {}

        self._load_dataset()
        self._compile_patterns()

    def _load_dataset(self) -> None:
        with self.csv_path.open("r", encoding="utf-8-sig") as fh:
            for row in csv.DictReader(fh):
                code = row["代码"].strip()
                prov = row["一级行政区"].strip()
                city = row["二级行政区"].strip()
                name = row["名称"].strip()
                level = row["级别"].strip()
                status = row["状态"].strip()
                end_raw = (row.get("变更/弃用时间") or "").strip()
                end_year = int(end_raw[:4]) if end_raw[:4].isdigit() else 9999
                new_codes = _parse_new_codes(row.get("新代码", ""))

                entry = AreaEntry(
                    code=code,
                    province_name=prov,
                    city_name=city,
                    name=name,
                    level=level,
                    status=status,
                    end_year=end_year,
                    new_codes=new_codes,
                )
                # 同一 code 在历史沿革表中可能因改名出现多行，保留“在用”版本作为主键代表
                prev = self.by_code.get(code)
                if prev is None or (prev.status != "在用" and status == "在用"):
                    self.by_code[code] = entry

                if level == "省级":
                    self.province_by_name[name] = entry
                    self.prov_index[name] = entry
                    short = _strip_province_suffix(name)
                    if short:
                        self.prov_index[short] = entry

                elif level == "地级":
                    if status == "在用" or (prov, name) not in self.city_by_prov_and_name:
                        self.city_by_prov_and_name[(prov, name)] = entry
                    aliases = _prefecture_aliases(name)
                    self.pref_full_index.setdefault(aliases[0], []).append(entry)
                    for alias in aliases[1:]:
                        if alias.endswith("州"):
                            self.pref_full_index.setdefault(alias, []).append(entry)
                        else:
                            self.pref_short_index.setdefault(alias, []).append(entry)

                elif level == "县级":
                    # 排除“市辖区/县/矿区/城区/郊区”等无独立识别价值的泛称
                    if name in ("市辖区", "县", "省直辖县级行政区划", "自治区直辖县级行政区划"):
                        continue
                    self.county_full_index.setdefault(name, []).append(entry)
                    short = _county_short_alias(name)
                    if short:
                        self.county_short_index.setdefault(short, []).append(entry)

        # 收集所有现行在用的省级/地级全称与简称，避免历史同名县级市（如1981-1996县级泰州市/白银市/东营市）
        # 劫持现行地级市并误细化为某一个市辖区（如海陵区/白银区/东营区）
        active_higher_names: set[str] = set()
        active_higher_shorts: set[str] = set()
        for ent in self.by_code.values():
            if ent.status == "在用" and ent.level in ("省级", "地级"):
                active_higher_names.add(ent.name)
                if ent.level == "省级":
                    active_higher_shorts.add(_strip_province_suffix(ent.name))
                else:
                    for al in _prefecture_aliases(ent.name):
                        active_higher_shorts.add(al)

        for key in list(self.county_full_index.keys()):
            filtered = [
                e
                for e in self.county_full_index[key]
                if not (e.status != "在用" and e.name in active_higher_names)
            ]
            if filtered:
                self.county_full_index[key] = filtered
            else:
                del self.county_full_index[key]

        for key in list(self.county_short_index.keys()):
            # 若县级简称与现行省/地级市名称相同（例如“东营”同时是东营市和东营区、“白银”同时是白银市和白银区），
            # 禁止用无后缀简称自动升级为县级区，必须正文明确写出“东营区”“白银区”才算县级！
            if key in active_higher_shorts or key in active_higher_names:
                del self.county_short_index[key]

        # 所有索引条目按“在用优先、最晚停用年份优先、代码升序”排序
        for idx_map in (
            self.pref_full_index,
            self.pref_short_index,
            self.county_full_index,
            self.county_short_index,
        ):
            for key, items in idx_map.items():
                dedup: dict[str, AreaEntry] = {}
                for it in items:
                    cur = dedup.get(it.code)
                    if cur is None or (cur.status != "在用" and it.status == "在用"):
                        dedup[it.code] = it
                idx_map[key] = sorted(
                    dedup.values(),
                    key=lambda e: (0 if e.status == "在用" else 1, -e.end_year, e.code),
                )

    def _compile_patterns(self) -> None:
        # 按名称长度降序编译正则，确保长地名优先匹配（如“黑龙江省”优先于“黑龙江”）
        def _build_re(keys: list[str]) -> re.Pattern[str]:
            ordered = sorted({k for k in keys if k}, key=len, reverse=True)
            return re.compile("|".join(re.escape(k) for k in ordered))

        self._prov_re = _build_re(list(self.prov_index.keys()))
        self._pref_full_re = _build_re(list(self.pref_full_index.keys()))
        self._pref_short_re = _build_re(list(self.pref_short_index.keys()))
        self._county_full_re = _build_re(list(self.county_full_index.keys()))
        self._county_short_re = _build_re(list(self.county_short_index.keys()))
        self._special_zone_re = _build_re([z[0] for z in SPECIAL_ZONES])
        self._special_zone_map = dict(SPECIAL_ZONES)

    def resolve_to_current(self, entry: AreaEntry) -> AreaEntry:
        """若命中历史弃用/变更区划，沿新代码链路自动映射到现行在用 GB/T 2260 区划。

        若原区划拆分为多个同市辖区（例如 2019 年莱芜市 -> 济南市莱芜区 + 钢城区），
        自动归并到其共同的现行上级地级市（如济南市 370100）。
        """
        cur = entry
        visited: set[str] = {cur.code}
        while cur.status != "在用" and cur.new_codes:
            if len(cur.new_codes) == 1:
                nxt_code = cur.new_codes[0]
                if nxt_code in visited:
                    break
                nxt = self.by_code.get(nxt_code)
                if nxt is None:
                    break
                visited.add(nxt_code)
                cur = nxt
            else:
                # 拆分到多个目标代码时，若所有目标归属同一个现行地级市，收敛至该现行地级市
                targets = [
                    self.resolve_to_current(self.by_code[c])
                    for c in cur.new_codes
                    if c in self.by_code and c not in visited
                ]
                parent_cities = {
                    (t.province_name, t.city_name)
                    for t in targets
                    if t.city_name and t.city_name != "直辖"
                }
                if len(parent_cities) == 1:
                    p_name, c_name = next(iter(parent_cities))
                    city_ent = self.city_by_prov_and_name.get((p_name, c_name))
                    if city_ent is not None:
                        return self.resolve_to_current(city_ent)
                # 若全在同一直辖市内拆分，收敛至该直辖市
                provs = {t.province_name for t in targets}
                if len(provs) == 1:
                    p_ent = self.province_by_name.get(next(iter(provs)))
                    if p_ent is not None:
                        return p_ent
                break
        # 若已停用地级市自身无新代码（areacodes 把变更记录在其下辖县级代码上，如 371200 莱芜市 -> 371202/371203 -> 济南市），
        # 通过其历史下辖县级代码的去向自动收敛至现行地级市！
        if cur.status != "在用" and cur.level == "地级" and not cur.new_codes:
            prefix4 = cur.code[:4]
            children = [
                e
                for e in self.by_code.values()
                if e.level == "县级" and e.code[:4] == prefix4 and e.new_codes
            ]
            if children:
                resolved_children = [self.resolve_to_current(ch) for ch in children]
                parent_cities = {
                    (t.province_name, t.city_name)
                    for t in resolved_children
                    if t.status == "在用" and t.city_name and t.city_name != "直辖"
                }
                if len(parent_cities) == 1:
                    p_name, c_name = next(iter(parent_cities))
                    city_ent = self.city_by_prov_and_name.get((p_name, c_name))
                    if city_ent is not None:
                        return self.resolve_to_current(city_ent)

        return cur

    def _entry_to_region(
        self,
        *,
        prov_entry: AreaEntry | None = None,
        pref_entry: AreaEntry | None = None,
        county_entry: AreaEntry | None = None,
        match_source: str = "",
    ) -> ResolvedRegion:
        # 按最精细层级自动回填并规范化上级省、市代码
        if county_entry is not None:
            c_cur = self.resolve_to_current(county_entry)
            # 若历史县级区划最终归并收敛到了地级市或直辖市（而非单一现行县级区），按其真实层级输出
            if c_cur.level == "省级":
                return self._entry_to_region(prov_entry=c_cur, match_source=match_source)
            if c_cur.level == "地级":
                return self._entry_to_region(pref_entry=c_cur, match_source=match_source)
            p_ent = self.province_by_name.get(c_cur.province_name)
            p_name = p_ent.name if p_ent else c_cur.province_name
            p_code = p_ent.code if p_ent else f"{c_cur.code[:2]}0000"

            if p_name in MUNICIPALITIES:
                city_name, city_code = p_name, p_code
            elif c_cur.city_name == "直辖" or not c_cur.city_name:
                # 省直辖县级市（如济源市、仙桃市、琼海市）
                city_name, city_code = c_cur.name, c_cur.code
            else:
                city_ent = self.city_by_prov_and_name.get((p_name, c_cur.city_name))
                if city_ent is not None:
                    city_ent = self.resolve_to_current(city_ent)
                    city_name, city_code = city_ent.name, city_ent.code
                else:
                    city_name, city_code = c_cur.city_name, f"{c_cur.code[:4]}00"

            return ResolvedRegion(
                province=p_name,
                province_code=p_code,
                city=city_name,
                city_code=city_code,
                county=c_cur.name,
                county_code=c_cur.code,
                adcode=c_cur.code,
                region_level="县级",
                match_source=match_source,
            )

        if pref_entry is not None:
            m_cur = self.resolve_to_current(pref_entry)
            # 若历史地级市整体并入某县级区（如莱芜市 -> 济南市莱芜区），直接按县级展开
            if m_cur.level == "县级":
                return self._entry_to_region(county_entry=m_cur, match_source=match_source)
            p_ent = self.province_by_name.get(m_cur.province_name)
            p_name = p_ent.name if p_ent else m_cur.province_name
            p_code = p_ent.code if p_ent else f"{m_cur.code[:2]}0000"
            return ResolvedRegion(
                province=p_name,
                province_code=p_code,
                city=m_cur.name,
                city_code=m_cur.code,
                county="",
                county_code="",
                adcode=m_cur.code,
                region_level="地级",
                match_source=match_source,
            )

        if prov_entry is not None:
            city_name = prov_entry.name if prov_entry.name in MUNICIPALITIES else ""
            city_code = prov_entry.code if prov_entry.name in MUNICIPALITIES else ""
            return ResolvedRegion(
                province=prov_entry.name,
                province_code=prov_entry.code,
                city=city_name,
                city_code=city_code,
                county="",
                county_code="",
                adcode=prov_entry.code,
                region_level="省级",
                match_source=match_source,
            )

        return ResolvedRegion(region_level="未知", match_source=match_source)

    def _extract_from_text(
        self,
        text: str,
        *,
        hint_province: AreaEntry | None = None,
        allow_bare_county: bool = False,
    ) -> tuple[AreaEntry | None, AreaEntry | None, AreaEntry | None]:
        """从单段受控文本中解析 (province, prefecture, county)，严格执行上下级一致性校验。"""
        cleaned = clean_text(text)
        if not cleaned:
            return hint_province, None, None

        # 0. 检查特殊经济新区 / 常用片区简称
        sz_m = self._special_zone_re.search(cleaned)
        if sz_m:
            p_code, c_code, x_code = self._special_zone_map[sz_m.group(0)]
            p_ent = self.by_code.get(p_code)
            c_ent = self.by_code.get(c_code) if c_code and c_code != p_code else None
            x_ent = self.by_code.get(x_code) if x_code else None
            if x_ent is not None:
                return p_ent, c_ent, x_ent
            if c_ent is not None:
                return p_ent, c_ent, None
            if hint_province is None and p_ent is not None:
                hint_province = p_ent

        # 1. 省级匹配
        prov_matches = [self.prov_index[m.group(0)] for m in self._prov_re.finditer(cleaned)]
        prov: AreaEntry | None = prov_matches[0] if prov_matches else hint_province

        # 2. 地级匹配（优先带后缀全称，再看安全简称；若有省份约束则优先同省）
        pref: AreaEntry | None = None
        for regex, idx_map in (
            (self._pref_full_re, self.pref_full_index),
            (self._pref_short_re, self.pref_short_index),
        ):
            for m in regex.finditer(cleaned):
                token = m.group(0)
                cands = idx_map[token]
                # 防止“吉林省”被吉林市全称误触或“海南移动”误触青海海南州
                if prov is not None:
                    same_prov = [c for c in cands if c.province_name == prov.name]
                    if same_prov:
                        pref = same_prov[0]
                        break
                    # 如果已有省份且候选都在外省，检查是否是全称（允许跨句细化）否则跳过
                    if regex is self._pref_short_re:
                        continue
                # 无省份约束时，若全局唯一归属同一省份，直接采用
                unique_provs = {c.province_name for c in cands}
                if len(unique_provs) == 1:
                    pref = cands[0]
                    if prov is None:
                        prov = self.province_by_name.get(pref.province_name)
                    break
            if pref is not None:
                break

        # 2.5 若尚未匹配地级市，对中山/北海等带“分公司”强锚点的特例放行
        if pref is None:
            for token, code in (("中山分公司", "442000"), ("北海分公司", "450500")):
                if token in cleaned and code in self.by_code:
                    pref = self.by_code[code]
                    if prov is None:
                        prov = self.province_by_name.get(pref.province_name)
                    break

        # 3. 县级匹配（优先带行政后缀全称，严格按上级省/市消歧）
        county: AreaEntry | None = None
        for m in self._county_full_re.finditer(cleaned):
            token = m.group(0)
            cands = self.county_full_index[token]
            # 过滤掉紧跟在“公司/集团”内部词干导致的极罕见误匹配
            picked = self._disambiguate_county(cands, prov=prov, pref=pref)
            if picked is not None:
                county = picked
                break

        # 4. 县级简称匹配（极严格：必须满足“已有上级省/市同域约束”或“紧跟强地理机构锚点”）
        if county is None and (allow_bare_county or prov is not None or pref is not None):
            for m in self._county_short_re.finditer(cleaned):
                token = m.group(0)
                cands = self.county_short_index[token]
                after = cleaned[m.end() : m.end() + 8]
                has_anchor = bool(
                    re.match(
                        r"^(?:分公司|公司|电信|移动|联通|铁塔|广电|算力|机房|数据中心|地区|片区|园区|高新|经开|中心|项目)",
                        after,
                    )
                )
                # 只有当（同省/同市唯一现行区划）或（全国唯一且紧跟强地理锚点）时才采纳
                if pref is not None:
                    same_pref = [
                        c
                        for c in cands
                        if c.province_name == pref.province_name
                        and (c.city_name == pref.name or c.code[:4] == pref.code[:4])
                    ]
                    if len({self.resolve_to_current(c).code for c in same_pref}) == 1:
                        county = same_pref[0]
                        break
                elif prov is not None and has_anchor:
                    same_prov = [c for c in cands if c.province_name == prov.name]
                    if len({self.resolve_to_current(c).code for c in same_prov}) == 1:
                        county = same_prov[0]
                        break
                elif allow_bare_county and has_anchor:
                    if (
                        len({self.resolve_to_current(c).code for c in cands}) == 1
                        and re.match(r"^(?:分公司|电信|移动|联通|铁塔)", after)
                    ):
                        county = cands[0]
                        break

        # 回补上级省/市
        if county is not None:
            c_cur = self.resolve_to_current(county)
            if prov is None:
                prov = self.province_by_name.get(c_cur.province_name)
        elif pref is not None and prov is None:
            p_cur = self.resolve_to_current(pref)
            prov = self.province_by_name.get(p_cur.province_name)

        return prov, pref, county

    def _disambiguate_county(
        self,
        cands: list[AreaEntry],
        *,
        prov: AreaEntry | None,
        pref: AreaEntry | None,
    ) -> AreaEntry | None:
        if pref is not None:
            same_pref = [
                c
                for c in cands
                if c.province_name == pref.province_name
                and (c.city_name == pref.name or c.code[:4] == pref.code[:4])
            ]
            # 若已明确匹配地级市（如“天水市”“衡水市分公司”），严禁跨市落到邻市县区
            if len({self.resolve_to_current(c).code for c in same_pref}) == 1:
                return same_pref[0]
            return None
        if prov is not None:
            same_prov = [c for c in cands if c.province_name == prov.name]
            if len({self.resolve_to_current(c).code for c in same_prov}) == 1:
                return same_prov[0]
            return None
        # 无上级省市约束时，仅当该带后缀县级全称在全国唯一归属同一现行区划时才采纳
        resolved_codes = {self.resolve_to_current(c).code for c in cands}
        if len(resolved_codes) == 1:
            return cands[0]
        return None

    def _is_national_hq(self, title: str, tenderee: str, project_name: str) -> bool:
        probe = clean_text(f"{tenderee} {title} {project_name}")
        # 若招标人明确是“XX分公司”且不属于上述专业子公司，不是全国集采
        if re.search(r"分公司", tenderee) and not any(
            kw in tenderee for kw in ("集团", "总部", "算网运营事业群")
        ):
            return False
        return any(kw in probe for kw in NATIONAL_HQ_KEYWORDS)

    def resolve(
        self,
        *,
        title: str = "",
        project_name: str = "",
        tenderee: str = "",
        supervisor: str = "",
        plain_text: str = "",
    ) -> ResolvedRegion:
        """按严格证据优先级解析单条公告的高精度行政区划与 GB/T 2260 代码。"""
        # 1) 优先从行政监督部门提取高可信省份先验（如“福建省通信管理局”）
        sup_prov: AreaEntry | None = None
        if supervisor:
            sup_prov, _, _ = self._extract_from_text(supervisor)

        # 2) Tier 1：招标人 + 标题 + 项目名称（项目归属最高可信来源）
        tier1_text = " ".join(x for x in (tenderee, title, project_name) if x)
        prov, pref, county = self._extract_from_text(
            tier1_text, hint_province=sup_prov, allow_bare_county=True
        )
        source = "title_tenderee" if (prov or pref or county) else ""

        # 若仅命中省份/地市，再从正文明确“建设/实施/交货地点”行做精细化补充（绝不跨省覆盖）
        if plain_text and county is None:
            loc_matches = BODY_LOCATION_RE.findall(plain_text)
            if loc_matches:
                loc_text = " ".join(loc_matches[:3])
                b_prov, b_pref, b_county = self._extract_from_text(
                    loc_text, hint_province=prov or sup_prov, allow_bare_county=False
                )
                if prov is None and (b_prov or b_pref or b_county):
                    prov, pref, county = b_prov, b_pref, b_county
                    source = "body_location"
                elif prov is not None:
                    # 同省下细化地市或区县
                    if b_county is not None and b_county.province_name == prov.name:
                        county = b_county
                        source = f"{source}+body_location" if source else "body_location"
                    elif pref is None and b_pref is not None and b_pref.province_name == prov.name:
                        pref = b_pref
                        source = f"{source}+body_location" if source else "body_location"

        # 3) Tier 2：仅行政监督部门有省份时采用监督部门省份
        if prov is None and sup_prov is not None:
            prov = sup_prov
            source = "supervisor"

        # 4) 若仍无省市，检查是否为集团总部 / 专业公司 / 工业和信息化部直属监管的全国集采
        if prov is None and pref is None and county is None:
            if (
                self._is_national_hq(title, tenderee, project_name)
                or "工业和信息化部" in supervisor
                or (
                    any(op in title for op in ("中国电信", "中国移动", "中国联通", "中国铁塔", "中国广电"))
                    and any(kw in title for kw in ("集中采购", "集采", "骨干", "全国", "框架采购", "示范试点", "平台建设", "建设工程"))
                )
            ):
                return ResolvedRegion(region_level="集团/全国", match_source="group_hq")

        # 5) Tier 3 兜底：仅扫描正文最前 260 字（开篇项目背景，且截断在“中标候选人/评标结果”之前）
        if prov is None and pref is None and county is None and plain_text:
            head = plain_text[:260]
            cut = re.search(r"(?:中标候选人|第一名|评标结果|招标代理机构|代理机构)", head)
            if cut:
                head = head[: cut.start()]
            h_prov, h_pref, h_county = self._extract_from_text(head, allow_bare_county=False)
            if h_prov or h_pref or h_county:
                prov, pref, county = h_prov, h_pref, h_county
                source = "body_head"

        if prov or pref or county:
            return self._entry_to_region(
                prov_entry=prov,
                pref_entry=pref,
                county_entry=county,
                match_source=source,
            )

        return ResolvedRegion(region_level="未知", match_source="")


@lru_cache(maxsize=1)
def get_default_region_resolver() -> RegionResolver:
    """进程级单例缓存，避免清洗数万条公告时重复加载 6,824 行区划表。"""
    return RegionResolver()
