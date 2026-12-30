# -*- coding: utf-8 -*-
"""
央视频 EPG 单次构建脚本（GitHub Actions / 计划任务版，纯标准库，无需 pip 安装）

与原文 yangshipin_epg.py 的区别：
  - 去掉 Flask 常驻服务与后台刷新线程，改成「跑一次就退出」
  - requests 换成 urllib，零第三方依赖
  - 结果直接写成 XMLTV 文件（可选同时输出 .xml.gz）
  - 一条节目都没抓到时以退出码 1 结束，让工作流变红、不覆盖线上好数据
  - 两天抓取、并发、失败重试、别名补齐等逻辑保持原样

用法：
  python yangshipin_epg.py
环境变量：
  OUT          输出文件名，默认 yangshipin.xml
  GZIP=1       同时输出 {OUT}.gz
  ONLY_YANGSHI=1  只保留央视
  EXTRA_DAYS   今天之外再抓几天，默认 1
  WORKERS      并发线程数，默认 6
"""
import gzip
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

# ---------------- 配置 ----------------
OUT = os.getenv("OUT", "yangshipin.xml")
MAKE_GZIP = os.getenv("GZIP", "0") == "1"
WORKERS = int(os.getenv("WORKERS", "6"))
ONLY_YANGSHI = os.getenv("ONLY_YANGSHI", "0") == "1"
EXTRA_DAYS = int(os.getenv("EXTRA_DAYS", "1"))

API_BASE = "https://capi.yangshipin.cn/api/oms/pc/"
EPG_BASE = "https://capi.yangshipin.cn/api/yspepg/program/"
PAGE_FALLBACK = "PG00000004"        # 「电视」页 id，导航接口失败时兜底
TZ = timezone(timedelta(hours=8))   # 节目时间按北京时间，与运行机器时区无关

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
    "Referer": "https://www.yangshipin.cn/tv/home",
    "Origin": "https://www.yangshipin.cn",
    "Accept": "*/*",
    "yspappid": "519748109",
    "platform": "109",
    "app-platform": "pc",
    "app-version": "1.0.0",
}


def get_bytes(url, timeout=10):
    """取二进制内容（protobuf 接口返回的就是裸二进制）"""
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


# ---------------- 极简 protobuf wire 解析 ----------------
def _varint(buf, pos):
    result = shift = 0
    while True:
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not b & 0x80:
            return result, pos
        shift += 7


def pb_parse(buf):
    """返回 [(field_no, wire_type, value)]；wire_type=2 时 value 为 bytes"""
    out = []
    pos = 0
    n = len(buf)
    while pos < n:
        tag, pos = _varint(buf, pos)
        field, wire = tag >> 3, tag & 7
        if wire == 0:
            val, pos = _varint(buf, pos)
        elif wire == 2:
            length, pos = _varint(buf, pos)
            val = buf[pos:pos + length]
            pos += length
        elif wire == 1:
            val = buf[pos:pos + 8]
            pos += 8
        elif wire == 5:
            val = buf[pos:pos + 4]
            pos += 4
        else:
            break
        out.append((field, wire, val))
    return out


def _first(fields, no, wire=None):
    for f, w, v in fields:
        if f == no and (wire is None or w == wire):
            return v
    return None


def _text(fields, no):
    v = _first(fields, no, 2)
    if v is None:
        return ""
    try:
        return v.decode("utf-8", "replace").strip()
    except Exception:
        return ""


# ---------------- 数据抓取 ----------------
def fetch_page_id():
    """从首页导航接口找到 channelTag=2（电视）对应的页面 id"""
    url = f"{API_BASE}navigation/home_top_nav?{int(time.time() // 5)}"
    top = pb_parse(get_bytes(url, 10))
    if _first(top, 1, 0) != 200:
        return None
    data = _first(top, 2, 2)
    if not data:
        return None
    for f, w, v in pb_parse(data):
        if f == 2 and w == 2:
            cf = pb_parse(v)
            if _first(cf, 10, 0) == 2:
                page_id = _text(cf, 4)
                if page_id:
                    return page_id
    return None


def fetch_channels():
    """获取电视页的全部频道（pid / 名称 / 类型 / 可查日期）"""
    page_id = None
    try:
        page_id = fetch_page_id()
    except Exception as e:
        print(f"  [警告] 导航接口失败: {e}", flush=True)
    page_id = page_id or PAGE_FALLBACK
    url = f"{API_BASE}page/{page_id}?{int(time.time() // 5)}"
    top = pb_parse(get_bytes(url, 15))
    if _first(top, 1, 0) != 200:
        raise RuntimeError(f"page 接口返回 code={_first(top, 1, 0)}")
    data = _first(top, 2, 2) or b""
    channels = []
    seen = set()
    for f, w, v in pb_parse(data):
        if f != 2 or w != 2:          # feedModuleList
            continue
        module = pb_parse(v)
        for mf, mw, mv in module:
            if mf != 15 or mw != 2:   # dataTvChannelList
                continue
            ch = pb_parse(mv)
            pid = _text(ch, 4)
            name = _text(ch, 2)
            if not pid or not name or pid in seen:
                continue
            ctype = _text(ch, 11)     # yangshi=央视, weishi=卫视
            if ONLY_YANGSHI and ctype != "yangshi":
                continue
            dates = []
            for df, dw, x in ch:
                if df == 10 and dw == 2:
                    try:
                        dates.append(x.decode("utf-8", "replace").strip())
                    except Exception:
                        pass
            dates = [d for d in dates if d]
            seen.add(pid)
            channels.append({"pid": pid, "name": name, "type": ctype, "dates": set(dates)})
    return channels


def fetch_epg(pid, day):
    """抓取单个频道某天的节目单，day 格式 YYYYMMDD；返回 [{name, st, et}]"""
    url = f"{EPG_BASE}{pid}/{day}"
    last_err = None
    for _attempt in range(2):
        try:
            top = pb_parse(get_bytes(url, 10))
            code = _first(top, 1, 0)
            if code != 200:
                raise RuntimeError(f"code={code}")
            progs = []
            for f, w, v in top:
                if f != 2 or w != 2:
                    continue
                pf = pb_parse(v)
                name = _text(pf, 2)
                st = _first(pf, 3, 0)
                et = _first(pf, 4, 0)
                if not name or not st:
                    continue
                if not et or et <= st:
                    et = st + 1800
                progs.append({"name": name, "st": int(st), "et": int(et)})
            progs.sort(key=lambda p: p["st"])
            return progs
        except Exception as e:
            last_err = e
            time.sleep(0.6)
    raise RuntimeError(f"{pid}/{day}: {last_err}")


# ---------------- XML 生成 ----------------
def xml_escape(s):
    s = "".join(ch for ch in s if ch >= " " or ch in "\t\n\r")
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace('"', "&quot;").replace("'", "&apos;"))


def fmt_time(ts):
    return datetime.fromtimestamp(ts, TZ).strftime("%Y%m%d%H%M%S %z")


def build_alias_targets(channels):
    """常见播放列表写法 -> 央视频频道名；返回 {别名: 原频道名}"""
    names = {c["name"] for c in channels}
    alias = {}

    def add(a, base):
        a = (a or "").strip()
        if not a or a == base or a in names or a in alias:
            return
        alias[a] = base

    cgtn = {
        "CGTN": "CGTN-英语",
        "CGTN法语频道": "CGTN-法语",
        "CGTN俄语频道": "CGTN-俄语",
        "CGTN西班牙语频道": "CGTN-西语",
        "CGTN阿拉伯语频道": "CGTN-阿语",
        "CGTN外语纪录频道": "CGTN-纪录",
    }
    for ch in channels:
        n = ch["name"]
        m = re.fullmatch(r"CCTV(\d+)(\+?)", n)      # CCTV1 -> CCTV-1
        if m:
            add(f"CCTV-{m.group(1)}{m.group(2)}", n)
        if n == "CCTV16-HD":
            add("CCTV16", n)
        if n.startswith("CCTV16("):
            add("CCTV16-4K", n)
        if n.endswith("频道"):                       # CCTV风云剧场频道 -> CCTV风云剧场
            base = n[:-2]
            add(base, n)
            if "·" in base:
                add(base.replace("·", ""), n)
        if "·" in n:
            add(n.replace("·", ""), n)
        if n == "CCTV央视文化精品频道":
            add("CCTV央视精品", n)
        if n == "中国教育电视台1频道":
            add("中国教育1台", n)
        if n in cgtn:
            add(cgtn[n], n)
    # 4K 卫视复用对应卫视的节目单
    for base in ["湖南卫视", "江苏卫视", "浙江卫视", "东方卫视", "四川卫视",
                 "山东卫视", "北京卫视", "广东卫视", "深圳卫视"]:
        if base in names:
            add(base + "4K", base)
            add(base + "[4K]", base)
    return alias


def build_xml(channels, epg_by_channel):
    parts = ['<?xml version="1.0" encoding="UTF-8"?>',
             '<tv generator-info-name="yangshipin-epg">']
    pid_by_name = {c["name"]: c["pid"] for c in channels}
    raw_entries = [(c["pid"], c["name"]) for c in channels]
    for a, base in build_alias_targets(channels).items():
        raw_entries.append((pid_by_name[base], a))
    used = set()
    entries = []
    for pid, raw_id in raw_entries:
        cid = raw_id
        i = 2
        while cid in used:
            cid = f"{raw_id}-{i}"
            i += 1
        used.add(cid)
        entries.append((pid, cid))
        # 不写 lang 属性，兼容只认裸 display-name 的播放器
        parts.append(f'  <channel id="{xml_escape(cid)}">'
                     f'<display-name>{xml_escape(raw_id)}</display-name></channel>')
    count = 0
    for pid, cid in entries:
        for p in epg_by_channel.get(pid, []):
            parts.append(f'  <programme start="{fmt_time(p["st"])}" stop="{fmt_time(p["et"])}" '
                         f'channel="{xml_escape(cid)}">')
            parts.append(f'    <title lang="zh">{xml_escape(p["name"])}</title>')
            parts.append('  </programme>')
            count += 1
    parts.append('</tv>')
    return "\n".join(parts), count


# ---------------- 主流程 ----------------
def main():
    t0 = time.time()
    days = [(datetime.now(TZ) + timedelta(days=i)).strftime("%Y%m%d")
            for i in range(max(0, EXTRA_DAYS) + 1)]
    print(f">>> 开始抓取央视频 EPG（{', '.join(days)}）", flush=True)

    try:
        channels = fetch_channels()
    except Exception as e:
        print(f"  [错误] 获取频道列表失败: {e}", flush=True)
        return 1
    if not channels:
        print("  [错误] 频道列表为空", flush=True)
        return 1
    print(f"  频道数：{len(channels)}", flush=True)

    tasks = []
    for ch in channels:
        for day in days:
            if ch["dates"]:
                iso = f"{day[:4]}-{day[4:6]}-{day[6:]}"
                if iso not in ch["dates"]:
                    continue
            tasks.append((ch["pid"], day))

    epg = {ch["pid"]: [] for ch in channels}
    ok = 0
    failed = 0

    def work(pid, day):
        return pid, day, fetch_epg(pid, day)

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futs = [pool.submit(work, pid, day) for pid, day in tasks]
        for fut in as_completed(futs):
            try:
                pid, _day, res = fut.result()
            except Exception as e:
                failed += 1
                print(f"  [失败] {e}", flush=True)
                continue
            if res:
                epg[pid].extend(res)
                ok += 1

    total = sum(len(v) for v in epg.values())
    if total == 0:
        print("  本轮未抓到任何节目，放弃写入（保留线上旧文件）", flush=True)
        return 1

    for pid in epg:
        dedup = {}
        for p in epg[pid]:
            dedup[(p["st"], p["et"], p["name"])] = p
        epg[pid] = sorted(dedup.values(), key=lambda p: p["st"])

    xml, prog_count = build_xml(channels, epg)
    with open(OUT, "w", encoding="utf-8", newline="\n") as fp:
        fp.write(xml)
    size = len(xml.encode("utf-8"))
    print(f">>> 完成：{ok}/{len(tasks)} 个频道日请求成功，{prog_count} 条节目，"
          f"{size / 1024:.0f} KB，耗时 {time.time() - t0:.1f}s", flush=True)

    if MAKE_GZIP:
        with gzip.open(OUT + ".gz", "wb") as fp:
            fp.write(xml.encode("utf-8"))
        print(f"  已输出 {OUT}.gz", flush=True)

    # 频道清单另存一份，方便对照播放器里的频道名
    with open("yangshipin_channels.json", "w", encoding="utf-8", newline="\n") as fp:
        json.dump([{"pid": c["pid"], "name": c["name"], "type": c["type"]} for c in channels],
                  fp, ensure_ascii=False, indent=1)

    # 写入 GitHub Actions 摘要（本地运行时该变量不存在，自动跳过）
    summary = os.getenv("GITHUB_STEP_SUMMARY")
    if summary:
        try:
            with open(summary, "a", encoding="utf-8") as fp:
                fp.write(f"频道数 {len(channels)}，节目 {prog_count} 条，"
                         f"失败 {failed} 个请求，耗时 {time.time() - t0:.1f}s\n")
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
