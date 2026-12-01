"""基于 yescallop/areacodes (GB/T 2260) 的高精度行政区划解析单元测试。"""

from miit_crawler.cleaning.region_resolver import get_default_region_resolver


def test_province_city_county_precision() -> None:
    r = get_default_region_resolver()

    # 1. 地市 + 区县（吴江 -> 320509 江苏省苏州市吴江区）
    reg = r.resolve(
        title="中国电信股份有限公司苏州分公司吴江算力中心3号机楼创新机房机电EPC总承包项目中标候选人公示",
        tenderee="中国电信股份有限公司苏州分公司",
    )
    assert reg.province == "江苏省"
    assert reg.province_code == "320000"
    assert reg.city == "苏州市"
    assert reg.city_code == "320500"
    assert reg.county == "吴江区"
    assert reg.county_code == "320509"
    assert reg.adcode == "320509"
    assert reg.region_level == "县级"

    # 2. 省 + 市 + 区（温州市龙湾 -> 330303 浙江省温州市龙湾区）
    reg_lw = r.resolve(
        title="中国铁塔股份有限公司浙江省分公司2026年温州市龙湾机场大道及周边改造提升综合通信线路迁改采购项目",
        tenderee="中国铁塔股份有限公司浙江省分公司",
    )
    assert reg_lw.province == "浙江省"
    assert reg_lw.city == "温州市"
    assert reg_lw.county == "龙湾区"
    assert reg_lw.adcode == "330303"

    # 3. 自治州与普通地级市（黔南 -> 522700，舟山 -> 330900）
    reg_qn = r.resolve(
        title="2026-2028年中国电信黔南分公司水泥电杆物资框架采购项目中标候选人公示",
        tenderee="中国电信黔南分公司",
    )
    assert reg_qn.province == "贵州省"
    assert reg_qn.city == "黔南布依族苗族自治州"
    assert reg_qn.adcode == "522700"
    assert reg_qn.region_level == "地级"

    reg_zs = r.resolve(
        title="中国电信舟山分公司2027-2028年通信管道工程施工服务采购项目招标公告",
        tenderee="中国电信股份有限公司舟山分公司",
    )
    assert reg_zs.province == "浙江省"
    assert reg_zs.city == "舟山市"
    assert reg_zs.adcode == "330900"

    # 4. 特殊经济新区（临港信息园区 -> 上海市浦东新区 310115）
    reg_lg = r.resolve(title="中国电信临港信息园区算力池DC舱采购项目中标候选人公示")
    assert reg_lg.province == "上海市"
    assert reg_lg.city == "上海市"
    assert reg_lg.county == "浦东新区"
    assert reg_lg.adcode == "310115"


def test_historical_code_forwarding() -> None:
    r = get_default_region_resolver()

    # 历史“莱芜市”（2019 撤市并入济南市，拆分为莱芜区+钢城区 -> 自动收敛至济南市 370100）
    reg_lw = r.resolve(title="2016年中国移动莱芜市分公司通信管道施工项目")
    assert reg_lw.province == "山东省"
    assert reg_lw.city == "济南市"
    assert reg_lw.adcode == "370100"

    # 历史“吴江市”（2012 撤市设区 -> 苏州市吴江区 320509）
    reg_wj = r.resolve(title="2011年中国电信吴江市分公司宽带接入施工项目")
    assert reg_wj.province == "江苏省"
    assert reg_wj.city == "苏州市"
    assert reg_wj.county == "吴江区"
    assert reg_wj.adcode == "320509"

    # 历史“崇文区”（2010 并入北京市东城区 110101）
    reg_cw = r.resolve(title="2009年北京市崇文区基站配套改造工程")
    assert reg_cw.province == "北京市"
    assert reg_cw.county == "东城区"
    assert reg_cw.adcode == "110101"


def test_false_positive_suppression_and_national_hq() -> None:
    r = get_default_region_resolver()

    # 海南省绝不能误匹配青海省海南藏族自治州
    reg_hn = r.resolve(
        title="中国移动通信集团海南有限公司2026至2028年通信杆基础工程项目_中标候选人公示",
        tenderee="中国移动通信集团海南有限公司",
    )
    assert reg_hn.province == "海南省"
    assert reg_hn.province_code == "460000"
    assert reg_hn.city == ""
    assert reg_hn.region_level == "省级"

    # “新建项目”绝不能误匹配江西省南昌市新建区；总部集采应归类为“集团/全国”
    reg_hq = r.resolve(
        title="2026年中国联通算网运营事业群智能网络中台统一流程中心新建项目中标候选人公示",
        tenderee="联通算网运营事业群",
        plain_text="第一名：江苏中天科技股份有限公司\n招标代理机构：福建省邮电规划设计院有限公司",
    )
    assert reg_hq.region_level == "集团/全国"
    assert reg_hq.province == ""
    assert reg_hq.adcode == ""

    # 正文里中标人的省份绝不能覆盖项目所属省份
    reg_no_hijack = r.resolve(
        title="2026年中国铁塔股份有限公司山东省分公司光缆物资采购项目中标候选人公示",
        tenderee="中国铁塔股份有限公司山东省分公司",
        plain_text="第一中标候选人：江苏中天科技股份有限公司\n招标代理机构：广东省公诚咨询有限公司",
    )
    assert reg_no_hijack.province == "山东省"
    assert reg_no_hijack.adcode == "370000"
    assert reg_no_hijack.county == ""

    # 同名历史县级市/同名市辖区回归保护：写“泰州市分公司/东营分公司/白银市/上海公司”必须停在对应地级/省级
    reg_tz = r.resolve(title="中国铁塔股份有限公司江苏省分公司2026年泰州市分公司管网改造项目")
    assert (reg_tz.province, reg_tz.city, reg_tz.county, reg_tz.adcode, reg_tz.region_level) == (
        "江苏省", "泰州市", "", "321200", "地级"
    )
    reg_dy = r.resolve(title="山东移动2026年东营分公司东营科技职业学院校园网项目")
    assert (reg_dy.province, reg_dy.city, reg_dy.county, reg_dy.adcode, reg_dy.region_level) == (
        "山东省", "东营市", "", "370500", "地级"
    )
    reg_sh = r.resolve(title="中国电信上海公司智能云能力中心2027年工程设计服务框架集中招标")
    assert (reg_sh.province, reg_sh.city, reg_sh.county, reg_sh.adcode, reg_sh.region_level) == (
        "上海市", "上海市", "", "310000", "省级"
    )
    reg_ty = r.resolve(title="中国电信天翼云2026年B系列服务器集中采购项目中标候选人公示")
    assert reg_ty.region_level == "集团/全国"
