"""关键流程自测（不依赖 pytest，直接 python -I tests/selftest.py 运行）。

覆盖：
1. CSV 校验：中文表头、重复 (样本,项目)、负数/非数字/空值/缺列/缺批次号
2. 端到端：上传 → 预览(增/改/删/不变分类) → 发布 → 登记版本/行数 → 下游文件哈希一致
3. 并发：两个页面从同一版本发起，仅一个发布成功，另一个 409 须重新预览
4. 崩溃恢复：文件缺失、文件被改坏、遗留临时文件、游离文件、改名后未提交
5. 撤回语义：整批替换后旧行消失；会话取消/重复发布防护
"""
import hashlib
import io
import os
import shutil
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from wq_publish.app import create_app
from wq_publish.storage import LIVE_FILENAME, ReceiptRejectedError
from wq_publish.validation import render_csv, validate_csv, validate_receipt_csv

PASS, FAIL = 0, 0
EXAMPLE_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                           "examples")


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✓ {name}")
    else:
        FAIL += 1
        print(f"  ✗ {name} {detail}")


def read_example(fname):
    with open(os.path.join(EXAMPLE_DIR, fname), "rb") as fh:
        return fh.read()


def upload(client, fname, batch_no="B1"):
    return client.post(
        "/preview",
        data={"batch_no": batch_no,
              "csv_file": (io.BytesIO(read_example(fname)), fname)},
        content_type="multipart/form-data",
    )


# ---------------- 1. 校验单元测试 ----------------
print("== 1. CSV 校验 ==")
rows, errs = validate_csv(read_example("batch_v1.csv"), "B1")
check("合法 CSV 通过并解析出 5 行", errs == [] and len(rows) == 5, str(errs))

rows, errs = validate_csv(read_example("batch_invalid.csv"), "B1")
check("重复(样本,项目)被拒", any("重复" in e for e in errs), str(errs))
check("负浓度被拒", any("负数" in e for e in errs), str(errs))
check("空浓度被拒", any("浓度为空" in e for e in errs), str(errs))
check("空项目被拒", any("检测项目为空" in e for e in errs), str(errs))

bad = "样本号,浓度\nS1,1.0\n".encode()
rows, errs = validate_csv(bad, "B1")
check("缺少检测项目列被拒", rows is None and any("表头" in e for e in errs), str(errs))

rows, errs = validate_csv(read_example("batch_v1.csv"), " ")
check("空批次号被拒", any("批次号" in e for e in errs), str(errs))

for text in ["S1,氨氮,nan", "S1,氨氮,inf", "S1,氨氮,abc"]:
    raw = f"样本号,检测项目,浓度\n{text}\n".encode()
    rows, errs = validate_csv(raw, "B1")
    check(f"非法浓度 {text!r} 被拒", rows is None and len(errs) > 0, str(errs))

raw_zero = "样本号,检测项目,浓度\nS1,氨氮,0\n".encode()
rows, errs = validate_csv(raw_zero, "B1")
check("零浓度（非负边界）通过", errs == [] and rows[0]["concentration"] == 0.0, str(errs))

# ---------------- 2-5. 端到端（隔离临时目录） ----------------
tmp = tempfile.mkdtemp(prefix="wq-selftest-")
data_dir = os.path.join(tmp, "data")
down_dir = os.path.join(tmp, "downstream")
app = create_app(data_dir=data_dir, downstream_dir=down_dir)
client = app.test_client()

print("== 2. 首次发布 v1 ==")
resp = upload(client, "batch_v1.csv", "BATCH-001")
check("预览页 200 且显示增删改", resp.status_code == 200
      and "新增".encode() in resp.data and "撤回".encode() in resp.data)
import re
m = re.search(rb'/publish/([0-9a-f]+)', resp.data)
check("预览页含发布令牌", m is not None)
token1 = m.group(1).decode()

resp = client.post(f"/publish/{token1}")
check("确认发布后 302 回首页", resp.status_code == 302)
reg = app.storage.current_registry()
check("登记为 v1、5 行", reg["current_version"] == 1 and reg["row_count"] == 5,
      f"got {dict(reg) if reg else None}")
live = os.path.join(down_dir, LIVE_FILENAME)
check("下游 CSV 已生成", os.path.exists(live))
file_hash = hashlib.sha256(open(live, "rb").read()).hexdigest()
check("文件哈希与登记一致", file_hash == reg["content_hash"])
check("下游目录无临时文件残留",
      not [n for n in os.listdir(down_dir) if n.startswith(".tmp-")])
resp = client.get("/published.csv")
check("已发布 CSV 可下载", resp.status_code == 200 and b"S001" in resp.data)
resp = client.post(f"/publish/{token1}")
check("同一会话不可重复发布（返回 409 过期页）", resp.status_code == 409
      and app.storage.get_session(token1)["status"] == "published")

print("== 3. 修订预览的增/改/删/不变分类 ==")
resp = upload(client, "batch_v2_revision.csv", "BATCH-002")
body = resp.data.decode()
# v2 相对 v1：S004氨氮新增；S001氨氮、S002COD 修改；S002氨氮 撤回；S001总磷/S003总磷 不变
check("新增 1 行", "+1" in body and "S004" in body)
check("修改 2 行", "~2" in body and "1.25" in body and "35.0" in body)
check("撤回 1 行（S002 氨氮）", "−1" in body and "S002" in body)
check("不变 2 行", "不变项 2" in body)
token2 = re.search(rb'/publish/([0-9a-f]+)', resp.data).group(1).decode()
client.post(f"/publish/{token2}")
reg = app.storage.current_registry()
check("发布后登记为 v2、5 行", reg["current_version"] == 2 and reg["row_count"] == 5)
current = app.storage.current_rows()
check("撤回生效：S002 氨氮已不存在",
      not any(r["sample_no"] == "S002" and r["analyte"] == "氨氮" for r in current))
check("修改生效：S001 氨氮=1.3",
      any(r["sample_no"] == "S001" and r["analyte"] == "氨氮"
          and r["concentration"] == 1.3 for r in current))
file_hash = hashlib.sha256(open(live, "rb").read()).hexdigest()
check("v2 文件哈希与登记一致", file_hash == reg["content_hash"])

print("== 4. 同版本并发修订：只允许一个成功 ==")
r_a = upload(client, "batch_v1.csv", "CONCUR-A")
r_b = upload(client, "batch_v2_revision.csv", "CONCUR-B")
tok_a = re.search(rb'/publish/([0-9a-f]+)', r_a.data).group(1).decode()
tok_b = re.search(rb'/publish/([0-9a-f]+)', r_b.data).group(1).decode()
ok = client.post(f"/publish/{tok_a}")
check("A 发布成功 → v3", ok.status_code == 302
      and app.storage.current_registry()["current_version"] == 3)
conflict = client.post(f"/publish/{tok_b}")
check("B 发布被拒并返回 409 过期预览页", conflict.status_code == 409
      and "该预览已过期".encode() in conflict.data)
sess_b = app.storage.get_session(tok_b)
check("B 会话被标记 obsolete", sess_b["status"] == "obsolete")
reg_before = app.storage.current_registry()["current_version"]
retry = upload(client, "batch_v2_revision.csv", "CONCUR-B-RETRY")
tok_b2 = re.search(rb'/publish/([0-9a-f]+)', retry.data).group(1).decode()
client.post(f"/publish/{tok_b2}")
check("B 重新预览后可发布 → v4",
      app.storage.current_registry()["current_version"] == reg_before + 1)
check("A 的发布未被覆盖：v4 文件行数=5",
      app.storage.current_registry()["row_count"] == 5)

print("== 5. 崩溃后重启自动恢复 ==")
# 5a 下游文件被删除
os.unlink(live)
app2 = create_app(data_dir=data_dir, downstream_dir=down_dir)
reg = app2.storage.current_registry()
check("5a 文件缺失后重建且哈希与登记一致",
      os.path.exists(live)
      and hashlib.sha256(open(live, "rb").read()).hexdigest() == reg["content_hash"])

# 5b 文件被外部改坏
with open(live, "ab") as fh:
    fh.write(b"CORRUPTED\n")
app3 = create_app(data_dir=data_dir, downstream_dir=down_dir)
reg = app3.storage.current_registry()
check("5b 损坏文件被按登记重写",
      hashlib.sha256(open(live, "rb").read()).hexdigest() == reg["content_hash"])

# 5c 遗留半写临时文件
tmp_orphan = os.path.join(down_dir, ".tmp-publish-deadbeef.csv")
open(tmp_orphan, "wb").write(b"partial")
create_app(data_dir=data_dir, downstream_dir=down_dir)
check("5c 遗留临时文件被清理", not os.path.exists(tmp_orphan))

# 5d 下游目录出现未登记游离文件
stranger = os.path.join(down_dir, "stranger.csv")
open(stranger, "wb").write(b"x")
create_app(data_dir=data_dir, downstream_dir=down_dir)
check("5d 游离文件被移入 quarantine",
      not os.path.exists(stranger)
      and any(f.endswith("stranger.csv")
              for f in os.listdir(os.path.join(data_dir, "quarantine"))))

# 5e 模拟“文件已改名但事务未提交”：文件内容比登记新，重启应回滚到登记版本
with app3.storage._connect() as conn:
    old_csv = app3.storage._render_version(conn, reg["current_version"])
newer = render_csv([{"sample_no": "ZX", "analyte": "氨氮", "concentration": 9.9}])
app3.storage._atomic_write(newer)
check("预置：文件已被换成未登记的新版本",
      open(live, "rb").read().decode() != old_csv)
app4 = create_app(data_dir=data_dir, downstream_dir=down_dir)
check("5e 改名后未提交 → 恢复为登记的完整旧版",
      open(live, "rb").read().decode() == old_csv)
events = app4.storage.recent_events(50)
check("恢复动作写入事件日志", any(e["kind"] == "recover" for e in events))

print("== 6. 会话取消 ==")
r = upload(client, "batch_v1.csv", "CANCEL-ME")
tok = re.search(rb'/publish/([0-9a-f]+)', r.data).group(1).decode()
v_before = app.storage.current_registry()["current_version"]
client.post(f"/cancel/{tok}")
check("取消后发布被拒绝（409 且会话 cancelled）",
      client.post(f"/publish/{tok}").status_code == 409
      and app.storage.get_session(tok)["status"] == "cancelled")
check("取消不影响当前版本",
      app.storage.current_registry()["current_version"] == v_before)

# ---------------- 7. 回执校验单元测试 ----------------
print("== 7. 回执 CSV 校验 ==")
header_only = "样本号,检测项目,浓度\n".encode()
rows, errs = validate_receipt_csv(header_only)
check("仅表头回执合法：零条接收（rows=[] 且无错误）", errs == [] and rows == [], str(errs))

dup = "样本号,检测项目,浓度\nS1,氨氮,1.0\nS1,氨氮,1.1\n".encode()
rows, errs = validate_receipt_csv(dup)
check("重复(样本,项目)整份拒绝", rows is None and any("重复" in e for e in errs), str(errs))

for text in ["S1,氨氮,-1", "S1,氨氮,nan", "S1,氨氮,inf", "S1,氨氮,abc", "S1,氨氮,"]:
    raw = f"样本号,检测项目,浓度\n{text}\n".encode()
    rows, errs = validate_receipt_csv(raw)
    check(f"非法浓度 {text!r} 整份拒绝", rows is None and len(errs) > 0, str(errs))

rows, errs = validate_receipt_csv("样本号,浓度\nS1,1.0\n".encode())
check("缺列回执被拒", rows is None and any("表头" in e for e in errs), str(errs))
rows, errs = validate_receipt_csv(b"\xef\xbb\xbf" + header_only)
check("带 BOM 的仅表头回执同样合法", errs == [] and rows == [], str(errs))
rows, errs = validate_receipt_csv("样本号,检测项目,浓度\nS1,氨氮,0\n".encode())
check("零浓度边界通过", errs == [] and rows[0]["concentration"] == 0.0, str(errs))

# ---------------- 8-11. 对账端到端（独立隔离目录） ----------------
rtmp = tempfile.mkdtemp(prefix="wq-recon-")
rdata, rdown = os.path.join(rtmp, "data"), os.path.join(rtmp, "downstream")
rapp = create_app(data_dir=rdata, downstream_dir=rdown)
rclient = rapp.test_client()


def publish_version(fname, batch):
    """经完整 上传→预览→发布 流程产生一个新版本，返回版本号。"""
    resp = rclient.post(
        "/preview",
        data={"batch_no": batch,
              "csv_file": (io.BytesIO(read_example(fname)), fname)},
        content_type="multipart/form-data",
    )
    tok = re.search(rb'/publish/([0-9a-f]+)', resp.data).group(1).decode()
    rclient.post(f"/publish/{tok}")
    return rapp.storage.current_registry()["current_version"]


def receipt_bytes(rows):
    return render_csv(rows).encode("utf-8")


v1 = publish_version("batch_v1.csv", "RECON-V1")
v2 = publish_version("batch_v2_revision.csv", "RECON-V2")
check("准备：已发布 v1、v2", v1 == 1 and v2 == 2)

print("== 8. 对账报告：采齐 / 漏收 / 多收 / 浓度不符 / 零接收 ==")
pub1 = rapp.storage.version_rows(v1)
check("选定版本留存结果可独立取出（v1 共 5 行）", len(pub1) == 5)

# 8a 完全一致 → 采齐
rep = rapp.storage.save_reconciliation(v1, receipt_bytes(pub1), "exact.csv")
check("8a 全量一致：三类差异为 0 且标记采齐",
      rep["complete"] and rep["missing_count"] == rep["extra_count"]
      == rep["mismatch_count"] == 0 and rep["seq"] == 1, str(rep))
check("8a 接收行数=留存行数", rep["received_count"] == 5)
check("8a 采齐后首页可读到最新报告已采齐",
      rapp.storage.latest_report(v1)["complete"] is True)

# 8b 漏收 1 + 多收 1 + 浓度不符 1
partial = [dict(r) for r in pub1]
dropped = partial.pop(0)  # 漏收：S001 氨氮（排序后首行）
partial[0]["concentration"] = partial[0]["concentration"] + 10.0  # 改一个浓度 → 不符
partial.append({"sample_no": "S999", "analyte": "氨氮", "concentration": 7.7})  # 多收
rep2 = rapp.storage.save_reconciliation(v1, receipt_bytes(partial), "partial.csv")
check("8b 漏收 1 条（S001/氨氮）",
      rep2["missing_count"] == 1
      and rep2["detail"]["missing"][0]["sample_no"] == dropped["sample_no"]
      and rep2["detail"]["missing"][0]["analyte"] == dropped["analyte"])
check("8b 多收 1 条（S999）",
      rep2["extra_count"] == 1
      and rep2["detail"]["extra"][0]["sample_no"] == "S999")
check("8b 浓度不符 1 条且旧/新值都留存",
      rep2["mismatch_count"] == 1
      and rep2["detail"]["mismatch"][0]["received"]
      == rep2["detail"]["mismatch"][0]["published"] + 10.0)
check("8b 最新报告未采齐（采齐状态只由最新报告派生）",
      rapp.storage.latest_report(v1)["complete"] is False)
check("8b 报告只追加：旧的采齐报告仍可查看",
      len(rapp.storage.list_reports(v1)) == 2
      and rapp.storage.list_reports(v1)[1]["seq"] == 1
      and rapp.storage.list_reports(v1)[1]["complete"] is True)
check("8b 报告 id 可按 id 取回且明细完整",
      rapp.storage.get_report(rep2["id"])["detail"]["missing"]
      == rep2["detail"]["missing"])

# 8c 仅表头回执：零接收 → 全部漏收
rep0 = rapp.storage.save_reconciliation(v1, header_only, "empty.csv")
check("8c 零接收：漏收=全部 5 行、多收/不符为 0",
      rep0["received_count"] == 0 and rep0["missing_count"] == 5
      and rep0["extra_count"] == 0 and rep0["mismatch_count"] == 0
      and rep0["complete"] is False)

# 8d 再次传全量 → 重新采齐，不影响 v2
rep3 = rapp.storage.save_reconciliation(v1, receipt_bytes(pub1), "exact2.csv")
check("8d 重传全量后 v1 重新采齐、序号递增",
      rep3["complete"] and rep3["seq"] == 4
      and rapp.storage.latest_report(v1)["complete"] is True)
check("8d v1 共保留 4 份报告（旧报告不覆盖不删除）",
      len(rapp.storage.list_reports(v1)) == 4)
check("8d v2 尚无任何报告（对账按版本隔离）",
      rapp.storage.latest_report(v2) is None)

print("== 9. 失败回执整份拒绝，不改变上次完整报告 ==")
before = rapp.storage.latest_report(v1)
try:
    rapp.storage.save_reconciliation(v1, dup, "bad.csv")
    check("9 重复键回执抛出 ReceiptRejectedError", False)
except ReceiptRejectedError as exc:
    check("9 重复键回执抛出 ReceiptRejectedError", bool(exc.errors))
try:
    rapp.storage.save_reconciliation(v1, "样本号,检测项目,浓度\nS1,氨氮,x\n".encode(),
                                     "bad2.csv")
    check("9 非法浓度回执抛出 ReceiptRejectedError", False)
except ReceiptRejectedError:
    check("9 非法浓度回执抛出 ReceiptRejectedError", True)
after = rapp.storage.latest_report(v1)
check("9 拒绝后最新报告仍为上次完整报告（id/序号不变）",
      after["id"] == before["id"] and after["seq"] == before["seq"]
      and len(rapp.storage.list_reports(v1)) == 4)
check("9 发布版本与留存结果未被对账改动",
      rapp.storage.version_rows(v1) == pub1
      and rapp.storage.current_registry()["current_version"] == v2)

print("== 10. 多版本状态独立、新版本待对账、重启持久化 ==")
versions = rapp.storage.list_versions()
check("10 版本列表含 v1/v2（新→旧）",
      [v["version"] for v in versions] == [v2, v1])
v1_state = next(v for v in versions if v["version"] == v1)
v2_state = next(v for v in versions if v["version"] == v2)
check("10 v1 状态采齐、v2 状态尚待对账（None）",
      v1_state["recon_complete"] is True and v2_state["recon_complete"] is None)

# 给 v2 做一份未采齐报告，重启后全部仍可查看
rapp.storage.save_reconciliation(v2, header_only, "v2-empty.csv")
rapp_restart = create_app(data_dir=rdata, downstream_dir=rdown)
check("10 重启后 v1 仍为采齐、4 份报告可查",
      rapp_restart.storage.latest_report(v1)["complete"] is True
      and len(rapp_restart.storage.list_reports(v1)) == 4)
v2_rep = rapp_restart.storage.latest_report(v2)
check("10 重启后 v2 零接收报告仍在（漏收 5、未采齐）",
      v2_rep is not None and v2_rep["missing_count"] == 5
      and v2_rep["complete"] is False)
check("10 重启后版本列表状态正确",
      {v["version"]: v["recon_complete"]
       for v in rapp_restart.storage.list_versions()} == {v1: True, v2: False})
check("10 重启后可按 id 打开历史报告明细",
      rapp_restart.storage.get_report(rep2["id"])["detail"]["extra"][0]["sample_no"]
      == "S999")

print("== 11. 回执并发：先到的慢处理不被后到的覆盖（到达顺序即落库顺序） ==")
# 让第一份回执在持有顺序锁期间“处理很慢”，第二份回执晚到但处理很快
# 第一份内容为 v2 自己的全量留存（采齐），第二份为仅表头（零接收，未采齐）
pub2 = rapp.storage.version_rows(v2)
barrier = threading.Event()
order_seen = []


def slow_validate(raw):
    rows, errs = validate_receipt_csv(raw)
    if rows is not None and len(rows) == len(pub2):  # 第一份：全量数据，模拟慢处理
        order_seen.append("slow-start")
        barrier.wait(timeout=5)
        order_seen.append("slow-done")
    return rows, errs


# 直接在存储模块内打补丁（save_reconciliation 内部调用模块级函数）
from wq_publish import storage as storage_mod
storage_mod.validate_receipt_csv = slow_validate
results = {}


def first_upload():
    try:
        results["first"] = rapp.storage.save_reconciliation(
            v2, receipt_bytes(pub2), "slow-exact.csv")
    except Exception as exc:  # pragma: no cover
        results["first_err"] = exc


t1 = threading.Thread(target=first_upload)
t1.start()
deadline = time.time() + 5
while "slow-start" not in order_seen and time.time() < deadline:
    time.sleep(0.01)
# 此时 t1 持锁并阻塞；启动“晚到但快”的第二份（仅表头，零接收）
t2 = threading.Thread(
    target=lambda: results.setdefault(
        "second", rapp.storage.save_reconciliation(v2, header_only, "fast-empty.csv"))
)
t2.start()
time.sleep(0.3)
check("11 慢的第一份未完成时，第二份被顺序锁挡住",
      "second" not in results and "slow-done" not in order_seen)
barrier.set()
t1.join(timeout=5)
t2.join(timeout=5)
storage_mod.validate_receipt_csv = validate_receipt_csv  # 还原
check("11 两份回执均成功落库",
      "first" in results and "second" in results
      and not results.get("first_err"))
# v2 在第 10 段已有 1 份报告，故本次两份序号为 2、3；关键是相对顺序与到达顺序一致
check("11 落库顺序与到达顺序一致（先全量采齐、后零接收）",
      results["first"]["seq"] + 1 == results["second"]["seq"]
      and results["first"]["complete"] is True
      and results["second"]["complete"] is False)
check("11 最新报告是晚到的第二份（未采齐），早到的慢报告未反向覆盖",
      rapp.storage.latest_report(v2)["id"] == results["second"]["id"]
      and rapp.storage.latest_report(v2)["seq"] == results["second"]["seq"])
check("11 早到的第一份报告仍完整可查",
      rapp.storage.get_report(results["first"]["id"])["complete"] is True)

print("== 12. 对账页面路由与发布互不阻塞 ==")
resp = rclient.get("/reconcile")
check("12 对账页 200 且默认打开最新版本",
      resp.status_code == 200 and f"v{v2}".encode() in resp.data)
resp = rclient.get(f"/reconcile?version={v1}")
check("12 可切换查看历史 v1 及其 4 份报告",
      resp.status_code == 200 and b"#4" in resp.data and b"#1" in resp.data)
resp = rclient.get("/reconcile?version=999")
check("12 不存在版本返回 404", resp.status_code == 404)
resp = rclient.post(f"/reconcile/{v1}/upload",
                    data={"receipt_file": (io.BytesIO(dup), "dup.csv")},
                    content_type="multipart/form-data")
check("12 页面上传非法回执：302 回对账页且整份拒绝",
      resp.status_code == 302 and "/reconcile" in resp.headers["Location"])
resp = rclient.post(f"/reconcile/{v1}/upload",
                    data={"receipt_file": (io.BytesIO(header_only), "h.csv")},
                    content_type="multipart/form-data")
check("12 页面上传仅表头回执：302 跳转到新报告页",
      resp.status_code == 302
      and "/reconcile/report/" in resp.headers["Location"])
resp = rclient.get(resp.headers["Location"])
check("12 报告详情页可打开且展示漏收表",
      resp.status_code == 200 and "漏收".encode() in resp.data)
resp = rclient.get("/")
check("12 首页显示当前版本 v2 尚待/未采齐提示",
      resp.status_code == 200
      and (b"\xe5\xb0\x9a\xe5\xbe\x85\xe5\xaf\xb9\xe8\xb4\xa6" in resp.data
           or b"\xe6\x9c\xaa\xe9\x87\x87\xe9\xbd\x90" in resp.data))
# 对账期间仍可正常发布（对账不阻塞发布）
v1_before = rapp.storage.latest_report(v1)
v2_before = rapp.storage.latest_report(v2)
v3 = publish_version("batch_v1.csv", "RECON-V3")
check("12 对账活动后发布不受阻：产生 v3", v3 == 3)
v1_after = rapp.storage.latest_report(v1)
v2_after = rapp.storage.latest_report(v2)
check("12 发布新版本不改变旧版本对账结论（报告 id/序号/结论均不变）",
      v1_after["id"] == v1_before["id"] and v1_after["complete"] == v1_before["complete"]
      and v2_after["id"] == v2_before["id"] and v2_after["complete"] is False)
check("12 新版本 v3 初始即为尚待对账",
      next(v for v in rapp.storage.list_versions()
           if v["version"] == v3)["recon_complete"] is None)

shutil.rmtree(rtmp, ignore_errors=True)
shutil.rmtree(tmp, ignore_errors=True)
print(f"\n结果：{PASS} 通过，{FAIL} 失败")
sys.exit(1 if FAIL else 0)
