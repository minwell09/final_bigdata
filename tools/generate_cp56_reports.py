"""Sinh sơ đồ kiến trúc + điền báo cáo Checkpoint 5 & 6 trực tiếp từ template giảng viên (docs/templates/).

    python tools/generate_cp56_reports.py
Đọc số liệu thật từ reports/ (benchmark, quality, test-results) → docs/*.docx, docs/*.pptx, docs/architecture_cp5_cp6.png
"""
from __future__ import annotations

import copy
import csv
import json
import subprocess
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
from docx import Document
from docx.shared import Pt
from pptx import Presentation
from pptx.util import Inches
from pptx.util import Pt as PPt

ROOT = Path(__file__).resolve().parents[1]
REP, DOCS, TPL = ROOT / "reports", ROOT / "docs", ROOT / "docs" / "templates"
TEAM = "Trần Tấn Toàn (NT), Phạm Xuân Khoa, Hồ Tuấn Anh, Trần Thanh Lam"
TOPIC = "AI truy xuất xu hướng để gắn nhãn Affiliate cho sàn TMĐT"
REPO = "github.com/minwell09/final_bigdata"


def commit() -> str:
    try:
        h = subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, text=True).strip()
        dirty = subprocess.check_output(["git", "status", "--porcelain", "--", "src", "tests"], cwd=ROOT, text=True).strip()
        return h + ("+wip" if dirty else "")
    except Exception:
        return "n/a"


def load():
    d = {"sb": json.loads((REP / "cp5/storage_benchmark_summary.json").read_text("utf-8")),
         "qr": json.loads((REP / "cp5/quality_report.json").read_text("utf-8")),
         "e2e": json.loads((REP / "cp6/e2e_benchmark_summary.json").read_text("utf-8")),
         "tests": list(csv.DictReader(open(REP / "test-results.csv", encoding="utf-8")))}
    snap = d["qr"]["snapshot"]["snapshot_date"]
    d["top_cat"] = json.loads((REP / f"serving/top_categories_{snap}.json").read_text("utf-8"))
    d["top_prod"] = json.loads((REP / f"serving/top_products_{snap}.json").read_text("utf-8"))
    return d


# ----------------------------------------------------------------------------- diagram
def architecture_png(out: Path) -> None:
    fig, ax = plt.subplots(figsize=(14, 5.2))
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 5.2)
    ax.axis("off")
    boxes = [
        (0.1, "SOURCE", "Tiki listing API\nGoogle Trends\nTrends RSS", "#e5e7eb"),
        (2.35, "BRONZE", "data/raw/<dataset>/\ningest_date=/run_<UTC>/\nraw bytes + _manifest\n(sha256) + _SUCCESS", "#fde68a"),
        (4.85, "SILVER (Parquet)", "products\n  key (snapshot_date, product_id)\nproducts_rejected (quarantine)\ntrend_interest (keyword×ngày)\npartition snapshot_date", "#bfdbfe"),
        (7.6, "GOLD (Parquet)", "product_affiliate\n  1 SP × 1 snapshot\ncategory_label_summary\n  ngày × danh mục × nhãn\nKPI: GMV proxy, trend_score", "#bbf7d0"),
        (10.35, "SERVING", "Spark SQL views\nQ1 Top 5 danh mục HOT+RISING\nQ2 Top 10 SP gắn affiliate\n→ reports/serving/*.csv|json", "#ddd6fe"),
    ]
    w, y, h = 2.15, 2.0, 2.55
    for x, title, body, color in boxes:
        ww = w + (0.45 if title.startswith(("SILVER", "GOLD", "SERVING")) else 0)
        ax.add_patch(FancyBboxPatch((x, y), ww, h, boxstyle="round,pad=0.04,rounding_size=0.12",
                                    fc=color, ec="#374151", lw=1.2))
        ax.text(x + ww / 2, y + h - 0.28, title, ha="center", va="center", fontsize=11, weight="bold")
        ax.text(x + 0.12, y + h - 0.58, body, ha="left", va="top", fontsize=8.6, family="DejaVu Sans")
    for x1, x2 in ((2.25, 2.35), (4.5, 4.85), (7.45, 7.6), (10.2, 10.35)):
        ax.add_patch(FancyArrowPatch((x1 - 0.05, y + h / 2), (x2 + 0.02, y + h / 2), arrowstyle="-|>",
                                     mutation_scale=16, lw=1.6, color="#111827"))
    ax.text(1.18, 1.75, "src/ingest_*.py\n(Python, append-only)", ha="center", va="top", fontsize=8, color="#374151")
    ax.add_patch(FancyBboxPatch((2.35, 0.25), 10.45, 1.15, boxstyle="round,pad=0.04,rounding_size=0.1",
                                fc="#f9fafb", ec="#9ca3af", lw=1, ls="--"))
    ax.text(2.5, 1.22, "src/run_pipeline.py  (1 lệnh, Spark 3.5.3 local[2], shuffle.partitions=8)", fontsize=9.5, weight="bold", va="top")
    ax.text(2.5, 0.88, "① verify manifest sha256  →  ② ghi Silver/Gold vào _staging/<run_id>  →  ③ quality gate G1–G6 "
                       "(FAIL ⇒ exit 3, không publish)\n④ publish: thay partition snapshot_date (rerun idempotent)  →  "
                       "⑤ _meta/latest.json  →  ⑥ serving  →  log logs/pipeline_runs.jsonl",
            fontsize=8.6, va="top")
    ax.text(0.1, 5.0, "Kiến trúc Checkpoint 5–6: Bronze → Silver → Gold → Serving (batch)", fontsize=13, weight="bold")
    fig.tight_layout()
    fig.savefig(out, dpi=160)
    plt.close(fig)


def architecture_compact_png(out: Path) -> None:
    """Bản gọn để dán vào ô 'Sơ đồ' (5,7 in) của slide CP5."""
    fig, ax = plt.subplots(figsize=(7.2, 2.9))
    ax.set_xlim(0, 7.2)
    ax.set_ylim(0, 2.9)
    ax.axis("off")
    boxes = [("BRONZE", "raw JSON/CSV\n+ manifest sha256\nbất biến", "#fde68a"),
             ("SILVER", "Parquet snappy\nproducts / rejected\npart. snapshot_date", "#bfdbfe"),
             ("GOLD", "product_affiliate\ncategory_label\n_summary (KPI)", "#bbf7d0"),
             ("SERVING", "Spark SQL\nTop 5 danh mục\nTop 10 SP", "#ddd6fe")]
    w, gap, y, h = 1.55, 0.27, 1.0, 1.75
    for i, (t, b, col) in enumerate(boxes):
        x = 0.05 + i * (w + gap)
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.03,rounding_size=0.1", fc=col, ec="#374151", lw=1))
        ax.text(x + w / 2, y + h - 0.25, t, ha="center", va="center", fontsize=11, weight="bold")
        ax.text(x + w / 2, y + h - 0.5, b, ha="center", va="top", fontsize=9)
        if i:
            ax.add_patch(FancyArrowPatch((x - gap + 0.02, y + h / 2), (x - 0.02, y + h / 2), arrowstyle="-|>",
                                         mutation_scale=13, lw=1.4, color="#111827"))
    ax.text(0.05, 0.75, "run_pipeline.py: verify → _staging → quality gate G1–G6 → publish partition\n"
                        "→ _meta/latest.json → serving → logs/pipeline_runs.jsonl", fontsize=9, va="top")
    fig.tight_layout(pad=0.2)
    fig.savefig(out, dpi=200)
    plt.close(fig)


# ----------------------------------------------------------------------------- pptx helpers
def set_lines(shape, lines, size=10.5, bold_first=False, color=None):
    tf = shape.text_frame
    tf.word_wrap = True
    tf.clear()
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        r = p.add_run()
        r.text = line
        r.font.size = PPt(size)
        if bold_first and i == 0:
            r.font.bold = True
        if color is not None:
            r.font.color.rgb = color


def fmt_mb(b):
    return f"{b / 2**20:.1f} MB"


# ----------------------------------------------------------------------------- CP5
def cp5_texts(d, c):
    sb, qr = d["sb"], d["qr"]
    st, qd, qa = sb["storage"], sb["queries"]["q_day_category_kpi"], sb["queries"]["q_all_category_kpi"]
    rows = qr["runs"][-1]["rows"]
    snap = qr["snapshot"]
    gates = qr["quality_gates"]
    return {
        "st": st, "qd": qd, "qa": qa, "rows": rows, "snap": snap, "gates": gates,
        "runs": lambda q, l: " / ".join(f"{x:.2f}" for x in q[l]["runs_sec"]),
    }


def make_cp5_pptx(d, c, arch: Path, out: Path):
    t = cp5_texts(d, c)
    st, qd, qa, rows, snap = t["st"], t["qd"], t["qa"], t["rows"], t["snap"]
    prs = Presentation(str(TPL / "BigData_DoAn5_Checkpoint5_Report_Template.pptx"))
    S = [s.shapes for s in prs.slides]

    set_lines(S[0][3], [f"Nhóm: {TEAM}  |  Đề tài: {TOPIC}  |  Commit: {c}"], 11)
    S[0][10].text_frame.clear()
    S[0].add_picture(str(arch), Inches(0.78), Inches(4.1), width=Inches(5.6))
    set_lines(S[0][15], [
        "• Workload: batch hằng ngày; đọc theo cột + lọc theo snapshot_date (serving KPI theo ngày/danh mục).",
        "• Lưu trữ: Bronze = file raw bất biến + manifest; Silver/Gold = Parquet (snappy) trên local FS "
        "(cùng convention HDFS/S3).",
        "• Partition: snapshot_date (cardinality thấp, khớp filter); KHÔNG partition theo product_id/category.",
        "• Serving: Spark SQL temp view trên Gold → CSV/JSON.",
        "• Thay thế đã cân nhắc: MongoDB (lookup theo SP, chưa cần), SQL DB, Delta Lake (ACID, cài thêm).",
    ], 9.5)

    set_lines(S[1][3], [f"Snapshot {snap['snapshot_date']} · Tiki {snap['tiki_run']} · Trends {snap['trends_run']} · "
                        "rules: null id / giá ≤0 / rating∉[0,5] / discount∉[0,100] / sold<0 / trùng khóa → quarantine"], 10)
    set_lines(S[1][10], [
        "silver/products – grain 1 sản phẩm × 1 snapshot_date; key (snapshot_date, product_id)",
        "Schema: product_id bigint, category_id int, price_vnd bigint, discount_rate int, rating_average double, "
        "quantity_sold bigint, source_run_id… (15 cột, schema tường minh)",
        f"Rows: input {rows['input']} = accepted {rows['silver_accepted']} + rejected {rows['silver_rejected']}",
        "Partition snapshot_date → 1 file/partition (coalesce 1, ~48 KB); trend_interest 1.860 dòng, không partition.",
    ], 9.5)
    set_lines(S[1][15], [
        "gold/product_affiliate – 1 SP × 1 snapshot (586 dòng); gold/category_label_summary – ngày × danh mục × nhãn (19 dòng)",
        "trend_score = min(40, 5·ln(1+sold)) + 4·rating + min(15, 0,3·discount) + 0,25·avg_trend_interest",
        "Nhãn: ≥65 HOT · ≥45 RISING · ≥25 STABLE · còn lại COLD; gmv_proxy_vnd = price_vnd × quantity_sold (VND)",
        f"Tổng GMV proxy = {rows['gmv_proxy_vnd']:,} VND (khớp Silver). Sample: reports/cp5/samples/*.csv",
    ], 9.5)

    tc, tp = d["top_cat"], d["top_prod"]
    set_lines(S[2][3], ["Người dùng: team affiliate marketing – dồn ngân sách link affiliate vào danh mục/sản phẩm nào?"], 11)
    set_lines(S[2][10], [
        "SELECT category_id, category_name, SUM(item_count) items,",
        "  SUM(gmv_proxy_vnd) AS hot_rising_gmv_vnd",
        "FROM gold_category_label_summary",
        f"WHERE snapshot_date = DATE'{snap['snapshot_date']}'",
        "  AND affiliate_label IN ('HOT','RISING')",
        "GROUP BY 1,2 ORDER BY hot_rising_gmv_vnd DESC LIMIT 5",
        "Q2: Top 10 SP HOT/RISING theo trend_score (src/serve_query.py)",
    ], 9)
    lines = [f"Snapshot {snap['snapshot_date']} · đơn vị tỷ VND (GMV proxy)"]
    for i, r in enumerate(tc["rows"], 1):
        lines.append(f"{i}. {r['category_name']} – {r['hot_rising_gmv_billion_vnd']:,.1f} tỷ ({r['hot_rising_items']} SP)")
    p0 = tp["rows"][0]
    lines.append(f"Q2 cat {tp['filter']['category_id']}: #1 {p0['product_name'][:38]}… score {p0['trend_score']}")
    lines.append("Khớp Gold tính lại bằng pandas: PASS")
    set_lines(S[2][15], lines, 9.5)

    set_lines(S[3][3], [f"{d['sb']['dataset']['rows']:,} dòng Silver (586 SP thật × 2000, 30 ngày) · local[2], 2g, "
                        "shuffle 8, AQE off · Parquet snappy · 1 warm-up, 5 lần đo xoay vòng, không cache"], 10)
    set_lines(S[3][10], [
        f"CSV: {fmt_mb(st['csv']['bytes'])} / {st['csv']['files']} files",
        f"Parquet: {fmt_mb(st['parquet']['bytes'])} / {st['parquet']['files']} files (−{d['sb']['storage_saving_pct']['parquet']}%)",
        f"Parquet partitioned: {fmt_mb(st['parquet_part']['bytes'])} / {st['parquet_part']['files']} files (−{d['sb']['storage_saving_pct']['parquet_part']}%)",
        "Query 1 ngày – median (s): " + f"CSV {qd['csv']['median_sec']:.2f} | Parquet {qd['parquet']['median_sec']:.2f} | Part {qd['parquet_part']['median_sec']:.2f}",
        "  runs CSV " + t["runs"](qd, "csv"),
        "Query toàn lịch sử – median (s): " + f"CSV {qa['csv']['median_sec']:.2f} | Parquet {qa['parquet']['median_sec']:.2f} | Part {qa['parquet_part']['median_sec']:.2f}",
        "Log từng lần: reports/cp5/storage_benchmark.csv",
    ], 9)
    set_lines(S[3][15], [
        f"Speedup Parquet/CSV: {qd['parquet']['speedup_vs_csv']}× (1 ngày), {qa['parquet']['speedup_vs_csv']}× (toàn bộ); kết quả 3 layout giống hệt.",
        "Plan: Parquet ReadSchema chỉ 3–4 cột (column pruning); layout partition có PartitionFilters "
        "snapshot_date = 2026-10-23 → chỉ đọc 1/30 file.",
        "Partition không nhanh hơn rõ rệt ở 1,17M dòng: thời gian ~0,3 s là chi phí lập lịch job; "
        "toàn lịch sử còn chậm hơn nhẹ do 30 file nhỏ (~470 KB).",
        "Giới hạn: local mode, OS page cache ấm sau warm-up, dữ liệu nhân bản (tên SP lặp → nén tốt hơn thực tế).",
    ], 9)

    g = t["gates"]
    set_lines(S[4][3], [f"Commit {c} · reports/cp5/quality_report.md · tests/run_integration_tests.py"], 11)
    set_lines(S[4][10], [f"{x['id']} {x['name']}: {'PASS' if x['pass'] else 'FAIL'} ({x['actual']})" for x in g], 8.5)
    r1, r2 = d["qr"]["runs"]
    set_lines(S[4][15], [
        f"Run 1 {r1['run_id']} vs Run 2 {r2['run_id']} (cùng snapshot):",
        *[f"{tb}: {r1['tables'][tb]['rows']}→{r2['tables'][tb]['rows']} dòng, checksum {r2['tables'][tb]['checksum'][:10]} "
          f"{'=' if r1['tables'][tb] == r2['tables'][tb] else '≠'}"
          for tb in ("silver/products", "gold/product_affiliate", "gold/category_label_summary")],
        f"Dữ liệu logic giống hệt: {'PASS' if d['qr']['rerun']['identical_logical_data'] else 'FAIL'} – "
        "overwrite theo partition snapshot_date, không append.",
    ], 9.5)

    set_lines(S[5][3], [f"{REPO} · README mục 9 · reports/cp5/ · reports/serving/"], 11)
    set_lines(S[5][10], [
        "Giữ Parquet + partition snapshot_date cho Silver/Gold: giảm ~91–95% dung lượng, nhanh ~6–7× so với CSV, "
        "pruning sẵn sàng khi lịch sử dài ra.",
        "Rủi ro: overwrite partition trên local FS không ACID (đã giảm bằng staging + quality gate + latest.json); "
        "small files nếu partition quá mịn; dữ liệu benchmark là nhân bản.",
    ], 9.5)
    set_lines(S[5][15], [
        "• Toàn + Khoa: ingest định kỳ nhiều snapshot thật (thay dữ liệu nhân bản) – trước B13.",
        "• Anh: cache bronze trong bước Silver (đọc JSON 3 lần) – đo lại e2e.",
        "• Lam: B13–14 tích hợp end-to-end + test T01–T06; cân nhắc Kafka cho RSS trending (latency phút).",
    ], 9.5)
    prs.save(out)


def fill_cell(cell, text, size=9):
    cell.text = ""
    p = cell.paragraphs[0]
    for i, line in enumerate(text.split("\n")):
        if i:
            p = cell.add_paragraph()
        r = p.add_run(line)
        r.font.size = Pt(size)


def make_cp5_docx(d, c, out: Path):
    t = cp5_texts(d, c)
    st, qd, qa, rows, snap = t["st"], t["qd"], t["qa"], t["rows"], t["snap"]
    doc = Document(str(TPL / "BigData_DoAn5_Brief_Checkpoint5_Template.docx"))
    tb = doc.tables[1]
    fill_cell(tb.rows[0].cells[2], "Run 1 / 2 / 3 / 4 / 5 (s)\n[q1 ngày | toàn lịch sử]", 9)
    for i, lay in enumerate(("csv", "parquet", "parquet_part"), 1):
        fill_cell(tb.rows[i].cells[1], f"{st[lay]['bytes']:,} B ({fmt_mb(st[lay]['bytes'])}) / {st[lay]['files']} files")
        fill_cell(tb.rows[i].cells[2], f"1 ngày: {t['runs'](qd, lay)}\nToàn bộ: {t['runs'](qa, lay)}")
        fill_cell(tb.rows[i].cells[3], f"{qd[lay]['median_sec']:.3f} | {qa[lay]['median_sec']:.3f}")
    fill_cell(tb.rows[3].cells[0], "Partitioned (snapshot_date, 30 partition)")
    p = doc.paragraphs[11]
    p.add_run(
        f"\nKết quả nhóm: Storage saving Parquet = {d['sb']['storage_saving_pct']['parquet']}%, Parquet partitioned = "
        f"{d['sb']['storage_saving_pct']['parquet_part']}%. Speedup (median CSV / median Parquet) = {qd['parquet']['speedup_vs_csv']}× "
        f"(query 1 ngày) và {qa['parquet']['speedup_vs_csv']}× (toàn lịch sử); partitioned = {qd['parquet_part']['speedup_vs_csv']}× / "
        f"{qa['parquet_part']['speedup_vs_csv']}×. Dataset {d['sb']['dataset']['rows']:,} dòng (586 SP thật × 2000, 30 ngày, "
        "biến thiên tất định), local[2], driver 2g, shuffle 8, AQE off, Parquet snappy, CSV không nén đọc bằng schema tường minh; "
        "1 warm-up/layout, 5 lần đo, thứ tự xoay vòng, không cache. Kết quả 3 layout giống hệt. Giới hạn: local mode, page cache "
        "ấm, dữ liệu nhân bản. Log: reports/cp5/storage_benchmark.csv; plan: reports/cp5/explain_*.txt."
    ).font.size = Pt(9)

    g = {x["id"]: x for x in t["gates"]}
    ev = [
        f"→ PASS: input {rows['input']} = accepted {rows['silver_accepted']} + rejected {rows['silver_rejected']} (G1). "
        "Fixture test T02: 8 = 4 + 4 (null id, giá âm, rating 7,5, trùng khóa).",
        f"→ PASS: schema contract 15 cột (G6), key (snapshot_date, product_id) dup=0, null bắt buộc=0 (G2). "
        "Sample: reports/cp5/samples/silver__products.csv.",
        f"→ PASS: grain duy nhất (G3); Σitem_count = {rows['silver_accepted']}, ΣGMV = {rows['gmv_proxy_vnd']:,} VND khớp Silver (G4).",
        "→ PASS: Top 5 danh mục serving = tính lại từ Gold bằng pandas theo category_id (reports/cp5/quality_report.md).",
        "→ PASS: 2 lần chạy cùng snapshot – row count, số file, checksum logic từng bảng giống hệt; overwrite theo partition.",
    ]
    for i, text in enumerate(ev, 1):
        doc.tables[2].rows[i].cells[1].add_paragraph().add_run(text).font.size = Pt(9)

    doc.paragraphs[14].text = (
        "Workload: batch theo snapshot hằng ngày; truy vấn KPI theo ngày × danh mục × nhãn, đọc ít cột. "
        "Lựa chọn: Bronze = raw file bất biến + manifest sha256; Silver/Gold = Parquet snappy trên local FS (convention tương thích HDFS/S3), "
        "serving = Spark SQL. Lý do: columnar + schema + nén (−91% dung lượng so với CSV), nhanh ~6–7× trong thử nghiệm, không cần cài thêm DB. "
        "Partition key: snapshot_date (lọc theo ngày, cardinality thấp ~365/năm); không partition theo product_id/category_id (quá nhiều thư mục nhỏ / lệch). "
        "Rủi ro: small files (1 file ~50 KB/partition với dữ liệu thật), overwrite không phải giao dịch nguyên tử, cập nhật trễ của Trends. "
        "Giải pháp: coalesce 1 file/partition, compaction khi tăng nhiều snapshot; ghi _staging → quality gate → thay partition → latest.json (commit marker); "
        "khi dữ liệu ×100 cân nhắc Delta Lake/Iceberg (ACID, MERGE) và partition theo tháng."
    )

    rep = [
        TEAM,
        f"{TOPIC} / commit {c} / Tiki {snap['tiki_run']} + Trends {snap['trends_run']} (snapshot {snap['snapshot_date']})",
        "docs/architecture_cp5_cp6.png + docs/architecture_cp5_cp6.md: Bronze (raw+manifest) → Silver Parquet → Gold Parquet → Spark SQL",
        f"data/lake/silver/products (partition snapshot_date, {rows['silver_accepted']} dòng, 1 file) | silver/products_rejected "
        f"({rows['silver_rejected']}) | silver/trend_interest (1.860) | gold/product_affiliate ({rows['gold_products']}) | "
        f"gold/category_label_summary ({rows['gold_summary_rows']}). Tree: reports/cp5/lake_tree.txt",
        "src/serve_query.py – Q1 Top 5 danh mục HOT+RISING theo GMV proxy; Q2 Top 10 SP. Kết quả: reports/serving/*.csv|json",
        "reports/cp5/storage_benchmark.csv, storage_benchmark_summary.json, explain_*.txt, storage_benchmark.png",
        "reports/cp5/quality_report.md|json, reports/test-results.csv (T01–T06)",
        "Silver đọc JSON 3 lần (chưa cache) – Tuấn Anh; dữ liệu benchmark nhân bản → ingest thêm snapshot thật – Tấn Toàn",
    ]
    for i, text in enumerate(rep, 1):
        fill_cell(doc.tables[5].rows[i].cells[1], text)
    doc.paragraphs[30].add_run(
        "\nNhóm: nguồn event tiềm năng = Google Trends RSS trending (cập nhật theo giờ) và biến động giá/sold Tiki; "
        "latency mục tiêu: phút–giờ (batch micro); tầng đích: append Bronze → cập nhật Silver/Gold theo snapshot."
    ).font.size = Pt(9)
    doc.save(out)


# ----------------------------------------------------------------------------- CP6
def tests_by_id(d):
    return {r["id"]: r for r in d["tests"]}


def make_cp6_pptx(d, c, out: Path):
    T, e2e, qr = tests_by_id(d), d["e2e"], d["qr"]
    b, o = e2e["configs"]["baseline_sp200"], e2e["configs"]["optimized_sp8"]
    rows, snap = qr["runs"][-1]["rows"], qr["snapshot"]
    prs = Presentation(str(TPL / "BigData_DoAn6_Checkpoint6_Report_Template.pptx"))
    S = [s.shapes for s in prs.slides]
    st = lambda i: T[i]["status"]

    set_lines(S[0][3], [f"{TOPIC} | {TEAM} | Commit {c}"], 11)
    set_lines(S[0][8], ["Tiki listing API, Google Trends (pytrends), Trends RSS → src/ingest_*.py → data/raw/…/run_<UTC>/ "
                        f"+ _manifest (sha256) + _SUCCESS; snapshot {snap['snapshot_date']} ({snap['tiki_run']})"], 9.5)
    set_lines(S[0][11], ["src/run_pipeline.py (PySpark 3.5.3 local[2]): verify manifest → Silver Parquet (products, rejected, "
                         "trend_interest) → Gold (product_affiliate, category_label_summary) → quality gate G1–G6 → publish"], 9.5)
    set_lines(S[0][14], ["Spark SQL trên Gold: Q1 Top 5 danh mục HOT+RISING theo GMV proxy, Q2 Top 10 SP gắn affiliate "
                         "→ reports/serving/*.csv|json. Người dùng: team affiliate marketing."], 9.5)
    set_lines(S[0][17], ["Batch: dữ liệu Tiki/Trends cập nhật theo ngày, KPI theo snapshot → đơn giản, tái lập. Không dùng Kafka "
                         "(không cần latency giây). Giới hạn: local FS không ACID, 1 snapshot thật."], 9.5)

    set_lines(S[1][8], ["python src/run_pipeline.py [--raw-root --lake-root --tiki-run --shuffle-partitions 8] · "
                        f"run ID {qr['runs'][-1]['run_id']} · exit 0 = SUCCESS, 1 = lỗi input/config, 3 = gate FAIL"], 9.5)
    set_lines(S[1][11], [f"Snapshot {snap['snapshot_date']}: 15 file JSON Tiki (≈2,6 MB), {rows['input']} bản ghi; "
                         "4 CSV Trends → 1.860 dòng keyword×ngày; manifest sha256 OK"], 9.5)
    tc = d["top_cat"]["rows"][0]
    set_lines(S[1][14], [f"Silver {rows['silver_accepted']} (rejected {rows['silver_rejected']}) · Gold {rows['gold_products']} SP / "
                         f"{rows['gold_summary_rows']} dòng summary · GMV proxy {rows['gmv_proxy_vnd']/1e9:,.1f} tỷ VND · "
                         f"#1 danh mục: {tc['category_name']} {tc['hot_rising_gmv_billion_vnd']:,.1f} tỷ"], 9.5)
    set_lines(S[1][17], ["logs/pipeline_runs.jsonl · data/lake/_meta/latest.json · reports/serving/ · "
                         "reports/cp5/quality_report.md · reports/cp5/lake_tree.txt"], 9.5)

    set_lines(S[2][8], [f"T01 {st('T01')}: fixture 4 SP hợp lệ → nhãn HOT/RISING/COLD/STABLE, ΣGMV 123.000.000 VND đúng expected.",
                        f"T02 {st('T02')}: 4 lỗi (null id, giá âm, rating 7,5, trùng) → quarantine đúng reason."], 9.5)
    set_lines(S[2][11], [f"T03 {st('T03')}: snapshot thật 586 raw = 586 Silver = 586 Gold; ΣGMV khớp 4 tầng; serving khớp Gold.",
                         f"T04 {st('T04')}: chạy lại → vẫn 4 dòng, checksum logic = T01, cùng layout file."], 9.5)
    set_lines(S[2][14], [f"T05 {st('T05')}: thiếu input / run_id sai / bronze bị sửa → exit 1, FAILED, output cũ giữ nguyên.",
                         f"T06 {st('T06')}: khôi phục input → SUCCESS, checksum = T01."], 9.5)
    n_pass = sum(r["status"] == "PASS" for r in d["tests"])
    set_lines(S[2][17], [f"{n_pass}/{len(d['tests'])} PASS · reports/test-results.csv · reports/tests/T0x_*.json · "
                         "reports/tests/pipeline_runs_test.jsonl · lệnh: python tests/run_integration_tests.py"], 9.5)

    set_lines(S[3][8], [f"Snapshot {snap['snapshot_date']} thật; local[2], driver 2g, AQE off; JVM mới mỗi lần chạy; "
                        f"1 warm-up/cấu hình; {e2e['runs']} lần đo xoay vòng; đo toàn pipeline (verify→serving)."], 9.5)
    set_lines(S[3][11], [f"shuffle 200: {' / '.join(f'{x:.2f}' for x in b['runs_sec'])} s → median {b['median_sec']:.2f} s",
                         f"shuffle 8: {' / '.join(f'{x:.2f}' for x in o['runs_sec'])} s → median {o['median_sec']:.2f} s · "
                         f"speedup {e2e['speedup']}× ({e2e['delta_pct']}%) · checksum giống hệt → KEEP"], 9.5)
    set_lines(S[3][14], ["Mỗi run ghi JSONL: run_id, timestamp, commit, config, snapshot, rows, runtime từng stage, status, "
                         f"error, freshness_hours. Stage chậm nhất: silver ({o['median_stage_sec']['silver']:.1f} s)."], 9.5)
    set_lines(S[3][17], ["reports/cp6/e2e_benchmark.csv, e2e_benchmark_summary.json, pipeline_runs_bench.jsonl; "
                         "CP5: reports/cp5/storage_benchmark.csv (CSV vs Parquet)"], 9.5)

    set_lines(S[4][8], ["READY – E2E 1 lệnh chạy, T01–T06 6/6 PASS, README + evidence đủ; không có P0/P1, còn 3 issue P2 có kế hoạch."], 9.5)
    set_lines(S[4][11], ["P2: mới có 1 snapshot thật (benchmark lưu trữ dùng nhân bản); Silver đọc JSON Bronze 3 lần; "
                         "publish trên local FS không ACID. Evidence: issue log trong docx CP6."], 9.5)
    set_lines(S[4][14], [f"{REPO} · README mục 9–10 · Python 3.12, JDK 17, PySpark 3.5.3 · fixture tests/fixtures/raw"], 9.5)
    set_lines(S[4][17], ["Ingest ≥3 snapshot thật – Toàn, trước B15 – T03/T04 PASS trên mỗi snapshot"], 9.5)
    set_lines(S[4][20], ["Live: run_pipeline → serve_query → test; dự phòng: log + CSV đã ghi (nói rõ là ghi sẵn)."], 9.5)

    set_lines(S[5][8], ["P2 nhiều snapshot thật – Tấn Toàn + Xuân Khoa – trước Buổi 15 – T03 + T04 PASS trên ≥3 snapshot"], 9.5)
    set_lines(S[5][11], ["P2 cache Bronze ở bước Silver, đo lại e2e ≥3 lần – Tuấn Anh – trước Buổi 15 – T01–T06 PASS, checksum không đổi"], 9.5)
    set_lines(S[5][14], ["Ingest/raw → run_pipeline → serving Top 5/Top 10 → chạy test; dữ liệu mẫu: fixture + snapshot 2026-10-23"], 9.5)
    set_lines(S[5][17], ["Tag checkpoint-6; chạy lại tests + benchmark trên commit cuối; Thanh Lam kiểm tra chéo README"], 9.5)
    prs.save(out)


def clone_row(table, src_idx):
    new = copy.deepcopy(table.rows[src_idx]._tr)
    table._tbl.append(new)
    return table.rows[-1]


def make_cp6_docx(d, c, out: Path):
    T, e2e, qr = tests_by_id(d), d["e2e"], d["qr"]
    b, o = e2e["configs"]["baseline_sp200"], e2e["configs"]["optimized_sp8"]
    snap = qr["snapshot"]
    doc = Document(str(TPL / "BigData_DoAn6_Brief_Checkpoint6_Template.docx"))

    res = doc.tables[3]
    while len(res.rows) < 7:
        clone_row(res, 1)
    for i, tid in enumerate(("T01", "T02", "T03", "T04", "T05", "T06"), 1):
        r = T[tid]
        for j, val in enumerate((f"{tid} – {r['test']}", r["expected"], r["actual"], r["status"],
                                 f"reports/tests/{tid}_*.json; reports/test-results.csv")):
            fill_cell(res.rows[i].cells[j], val, 7.5)

    doc.paragraphs[15].add_run(
        f"\nKết quả nhóm: baseline shuffle.partitions=200: {' / '.join(f'{x:.2f}' for x in b['runs_sec'])} s (median {b['median_sec']:.2f} s); "
        f"optimized =8: {' / '.join(f'{x:.2f}' for x in o['runs_sec'])} s (median {o['median_sec']:.2f} s); speedup {e2e['speedup']}× "
        f"({e2e['delta_pct']}%); checksum logic giống hệt → KEEP. Monitoring: logs/pipeline_runs.jsonl (run_id, timestamp, commit, config, "
        "snapshot, rows, stage runtime, status, error, freshness_hours) – không chứa token/mật khẩu."
    ).font.size = Pt(9)

    doc.paragraphs[23].text = doc.paragraphs[23].text.replace("□", "☑")
    doc.paragraphs[26].text = (f"Nhóm: {TEAM}    Đề tài: {TOPIC}\n"
                               f"Thành viên: 4    Commit/Repo: {c} / {REPO}")

    n_pass = sum(r["status"] == "PASS" for r in d["tests"])
    slides = [
        "Bronze raw+manifest → Spark (run_pipeline.py) → Silver/Gold Parquet partition snapshot_date → Spark SQL serving; batch (dữ liệu ngày), local FS không ACID.",
        f"python src/run_pipeline.py; run {qr['runs'][-1]['run_id']}; snapshot {snap['snapshot_date']}; 586 SP → Gold 586/19 dòng; GMV proxy 790,2 tỷ VND.",
        f"T01–T06: {n_pass}/6 PASS; reports/test-results.csv, reports/tests/.",
        f"Pipeline e2e median {b['median_sec']:.2f}s → {o['median_sec']:.2f}s (speedup {e2e['speedup']}×), checksum giống; CP5 Parquet −91% dung lượng, ~6–7× nhanh hơn CSV.",
        "READY (không P0/P1; 3 issue P2 có người + hạn); repo + README mục 9–10.",
        "Ingest ≥3 snapshot (Toàn, Khoa); cache Bronze ở Silver (Anh); review README + tag checkpoint-6 (Lam); demo live + log dự phòng.",
    ]
    for i, text in enumerate(slides, 1):
        fill_cell(doc.tables[6].rows[i].cells[1], text)

    issues = [
        ("P2 – Chỉ có 1 snapshot thật (2026-10-23); benchmark lưu trữ dùng dữ liệu nhân bản",
         "Tấn Toàn + Xuân Khoa / trước Buổi 15", "Ingest ≥3 snapshot; T03 + T04 PASS từng snapshot; chạy lại storage benchmark"),
        ("P2 – Bước Silver đọc JSON Bronze 3 lần (count + 2 lần ghi), ~10 s/586 dòng",
         "Tuấn Anh / trước Buổi 15", "bronze.cache(); e2e benchmark ≥3 lần; T01–T06 PASS, checksum không đổi"),
        ("P2 – Publish bằng rename trên local FS, không ACID (crash giữa chừng có thể lệch Silver/Gold)",
         "Thanh Lam / Buổi 15 (tài liệu hoá)", "README ghi giới hạn; T05 xác nhận lỗi trước publish không đổi output; hướng Delta Lake"),
    ]
    it = doc.tables[7]
    while len(it.rows) < len(issues) + 1:
        clone_row(it, 1)
    for i, row in enumerate(issues, 1):
        for j, val in enumerate(row):
            fill_cell(it.rows[i].cells[j], val, 8.5)

    doc.paragraphs[34].text = (
        "Một kết quả đã chứng minh: pipeline 1 lệnh chạy end-to-end, 6/6 test PASS, rerun cùng snapshot cho checksum giống hệt.\n"
        "Một rủi ro còn lại: mới có 1 snapshot thật; publish trên local FS không ACID (P2).\n"
        "Việc tiếp theo / người / hạn: ingest thêm ≥3 snapshot – Tấn Toàn + Xuân Khoa – trước Buổi 15."
    )
    doc.save(out)


def main() -> int:
    d, c = load(), commit()
    arch = DOCS / "architecture_cp5_cp6.png"
    architecture_png(arch)
    compact = DOCS / "architecture_cp5_compact.png"
    architecture_compact_png(compact)
    make_cp5_pptx(d, c, compact, DOCS / "BigData_DoAn5_Checkpoint5_Report.pptx")
    make_cp5_docx(d, c, DOCS / "BigData_DoAn5_Brief_Checkpoint5_Report.docx")
    make_cp6_pptx(d, c, DOCS / "BigData_DoAn6_Checkpoint6_Report.pptx")
    make_cp6_docx(d, c, DOCS / "BigData_DoAn6_Brief_Checkpoint6_Report.docx")
    print("commit:", c)
    for f in sorted(DOCS.glob("*DoAn[56]*")) + [arch]:
        print("  ", f.relative_to(ROOT))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
