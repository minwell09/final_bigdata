"""Đồ án 5 – Storage layer: Bronze (raw) → Silver (Parquet sạch) → Gold (KPI affiliate).

Thư viện transform thuần (không tự ghi/publish) để `run_pipeline.py`, test và benchmark dùng chung.

Data contract
-------------
Bronze  : data/raw/<dataset>/ingest_date=YYYY-MM-DD/run_<UTC>/  (bất biến, có _manifest.json + _SUCCESS)
Silver  :
  silver/products            grain = 1 sản phẩm × 1 snapshot_date      key = (snapshot_date, product_id)
                             partition = snapshot_date
  silver/products_rejected   bản ghi bị cách ly + reject_reason        partition = snapshot_date
  silver/trend_interest      grain = 1 keyword × 1 ngày (Google Trends) key = (trend_group, keyword, trend_date)
                             không partition (≈1.8k dòng/snapshot, partition sẽ sinh small files)
Gold    :
  gold/product_affiliate     grain = 1 sản phẩm × 1 snapshot_date      key = (snapshot_date, product_id)
  gold/category_label_summary grain = snapshot_date × category_id × affiliate_label
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import PROJECT_ROOT

# Mapping nhóm từ khoá Google Trends → danh mục Tiki (giữ nguyên từ Đồ án 4)
GROUP_TO_CATS = {"g1": [1789, 1815], "g2": [1520], "g3": [1882], "g4": [931]}

# Ngưỡng nhãn affiliate (giữ nguyên công thức Đồ án 4)
LABEL_THRESHOLDS = [("HOT", 65.0), ("RISING", 45.0), ("STABLE", 25.0)]

# Schema tường minh cho phần tử `data[]` của Tiki listing API (chỉ cột cần dùng)
TIKI_ITEM_SCHEMA = T.StructType([
    T.StructField("id", T.LongType()),
    T.StructField("name", T.StringType()),
    T.StructField("brand_name", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("original_price", T.DoubleType()),
    T.StructField("discount_rate", T.DoubleType()),
    T.StructField("rating_average", T.DoubleType()),
    T.StructField("review_count", T.LongType()),
    T.StructField("quantity_sold", T.StructType([T.StructField("value", T.LongType())])),
])
TIKI_FILE_SCHEMA = T.StructType([T.StructField("data", T.ArrayType(TIKI_ITEM_SCHEMA))])

SILVER_PRODUCTS_COLUMNS = [
    ("snapshot_date", "date"), ("product_id", "bigint"), ("category_id", "int"),
    ("category_name", "string"), ("product_name", "string"), ("brand_name", "string"),
    ("price_vnd", "bigint"), ("original_price_vnd", "bigint"), ("discount_rate", "int"),
    ("rating_average", "double"), ("review_count", "bigint"), ("quantity_sold", "bigint"),
    ("source_run_id", "string"), ("source_file", "string"), ("source_position", "int"),
]
GOLD_PRODUCT_COLUMNS = [
    ("snapshot_date", "date"), ("product_id", "bigint"), ("category_id", "int"),
    ("category_name", "string"), ("product_name", "string"), ("price_vnd", "bigint"),
    ("quantity_sold", "bigint"), ("gmv_proxy_vnd", "bigint"), ("avg_trend_interest", "double"),
    ("sold_score", "double"), ("rating_score", "double"), ("discount_score", "double"),
    ("trend_boost", "double"), ("trend_score", "double"), ("affiliate_label", "string"),
]
GOLD_SUMMARY_COLUMNS = [
    ("snapshot_date", "date"), ("category_id", "int"), ("category_name", "string"),
    ("affiliate_label", "string"), ("item_count", "bigint"), ("total_sold", "bigint"),
    ("gmv_proxy_vnd", "bigint"), ("avg_trend_score", "double"),
]


# --------------------------------------------------------------------------- Bronze
@dataclass
class BronzeRun:
    dataset: str
    run_dir: Path
    run_id: str
    ingest_date: str
    manifest: dict


def find_bronze_run(raw_root: Path, dataset: str, run_id: str | None = None) -> BronzeRun:
    """Chọn run SUCCESS/PARTIAL (có _SUCCESS) mới nhất, hoặc đúng run_id được chỉ định."""
    base = raw_root / dataset
    if not base.is_dir():
        raise FileNotFoundError(f"Bronze dataset không tồn tại: {base}")
    runs = sorted(p for p in base.glob("ingest_date=*/run_*") if (p / "_SUCCESS").exists())
    if run_id:
        runs = [p for p in runs if p.name == run_id]
    if not runs:
        raise FileNotFoundError(f"Không có run _SUCCESS cho {dataset} (run_id={run_id}) trong {base}")
    run = runs[-1]
    manifest = json.loads((run / "_manifest.json").read_text(encoding="utf-8"))
    return BronzeRun(dataset, run, run.name, run.parent.name.split("=", 1)[1], manifest)


def verify_bronze(run: BronzeRun) -> list[str]:
    """Đối chiếu bytes + sha256 trong manifest với file thật; trả về danh sách lỗi."""
    errors = []
    for f in run.manifest.get("files", []):
        p = run.run_dir / f["file"]
        if not p.exists():
            errors.append(f"missing {p.name}")
            continue
        if p.stat().st_size != f["bytes"]:
            errors.append(f"size mismatch {p.name}")
            continue
        h = hashlib.sha256(p.read_bytes()).hexdigest()
        if h != f["sha256"]:
            errors.append(f"sha256 mismatch {p.name}")
    return errors


def category_names() -> dict[int, str]:
    cfg = json.loads((PROJECT_ROOT / "config" / "sources.json").read_text(encoding="utf-8"))
    return {int(c["id"]): c["name"] for c in cfg["tiki"]["categories"]}


# --------------------------------------------------------------------------- Silver
def read_bronze_products(spark: SparkSession, run: BronzeRun) -> DataFrame:
    """Đọc toàn bộ bản ghi sản phẩm của 1 run Tiki – mỗi phần tử data[] là 1 dòng input."""
    files = sorted(run.run_dir.glob("cat=*_page=*.json"))
    if not files:
        raise FileNotFoundError(f"Run {run.run_id} không có file cat=*_page=*.json")
    df = (
        spark.read.schema(TIKI_FILE_SCHEMA).option("multiLine", True)
        .json([p.as_posix() for p in files])
        .withColumn("source_path", F.input_file_name())
        .select("source_path", F.posexplode("data").alias("pos", "p"))
    )
    fname = F.regexp_extract("source_path", r"([^/]+\.json)$", 1)
    return df.select(
        F.lit(run.ingest_date).cast("date").alias("snapshot_date"),
        F.col("p.id").alias("product_id"),
        F.regexp_extract(fname, r"cat=(\d+)_", 1).cast("int").alias("category_id"),
        F.regexp_extract(fname, r"_page=(\d+)", 1).cast("int").alias("page"),
        (F.col("pos") + 1).cast("int").alias("source_position"),
        F.trim(F.col("p.name")).alias("product_name"),
        F.col("p.brand_name").alias("brand_name"),
        F.col("p.price").alias("price"),
        F.col("p.original_price").alias("original_price"),
        F.col("p.discount_rate").alias("discount_rate"),
        F.col("p.rating_average").alias("rating_average"),
        F.col("p.review_count").alias("review_count"),
        F.col("p.quantity_sold.value").alias("quantity_sold"),
        F.lit(run.run_id).alias("source_run_id"),
        fname.alias("source_file"),
    )


def build_silver_products(spark: SparkSession, bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Áp quy tắc chất lượng → (accepted, rejected). Mỗi input row thuộc đúng 1 trong 2."""
    names = category_names()
    name_map = F.create_map(*[x for k, v in names.items() for x in (F.lit(k), F.lit(v))])

    reason = (
        F.when(F.col("product_id").isNull(), "null_product_id")
        .when(F.col("product_name").isNull() | (F.col("product_name") == ""), "empty_product_name")
        .when(F.col("category_id").isNull() | name_map[F.col("category_id")].isNull(), "unknown_category")
        .when(F.col("price").isNull() | (F.col("price") <= 0), "invalid_price")
        .when(F.col("rating_average").isNotNull()
              & ((F.col("rating_average") < 0) | (F.col("rating_average") > 5)), "invalid_rating")
        .when(F.col("discount_rate").isNotNull()
              & ((F.col("discount_rate") < 0) | (F.col("discount_rate") > 100)), "invalid_discount_rate")
        .when(F.col("quantity_sold").isNotNull() & (F.col("quantity_sold") < 0), "negative_quantity_sold")
    )
    tagged = bronze.withColumn("reject_reason", reason)

    # Dedupe theo business key (snapshot_date, product_id): giữ bản ghi đầu tiên theo vị trí nguồn
    w = Window.partitionBy("snapshot_date", "product_id").orderBy("category_id", "page", "source_position")
    valid = tagged.filter(F.col("reject_reason").isNull()).withColumn("_rn", F.row_number().over(w))
    dup = valid.filter("_rn > 1").withColumn("reject_reason", F.lit("duplicate_key")).drop("_rn")
    accepted = valid.filter("_rn = 1").drop("_rn", "reject_reason")

    rejected = tagged.filter(F.col("reject_reason").isNotNull()).unionByName(dup)
    rejected = rejected.select(
        "snapshot_date", "product_id", "category_id", "product_name",
        F.col("price").cast("double").alias("price"), F.col("rating_average").cast("double"),
        F.col("discount_rate").cast("double"), F.col("quantity_sold").cast("bigint"),
        "source_run_id", "source_file", "source_position", "reject_reason",
    )

    # Null policy: brand rỗng → "UNKNOWN"; rating/discount/review/sold thiếu → 0 (Tiki bỏ trường khi chưa có)
    silver = accepted.select(
        "snapshot_date", "product_id", "category_id",
        name_map[F.col("category_id")].alias("category_name"),
        "product_name",
        F.coalesce(F.nullif(F.trim("brand_name"), F.lit("")), F.lit("UNKNOWN")).alias("brand_name"),
        F.col("price").cast("bigint").alias("price_vnd"),
        F.coalesce(F.col("original_price"), F.col("price")).cast("bigint").alias("original_price_vnd"),
        F.coalesce(F.col("discount_rate"), F.lit(0)).cast("int").alias("discount_rate"),
        F.coalesce(F.col("rating_average"), F.lit(0.0)).cast("double").alias("rating_average"),
        F.coalesce(F.col("review_count"), F.lit(0)).cast("bigint").alias("review_count"),
        F.coalesce(F.col("quantity_sold"), F.lit(0)).cast("bigint").alias("quantity_sold"),
        "source_run_id", "source_file", "source_position",
    )
    return silver, rejected


def build_silver_trend_interest(spark: SparkSession, run: BronzeRun) -> DataFrame:
    """Unpivot interest_over_time_g*.csv (wide: date × keyword) → long (keyword × ngày)."""
    frames = []
    for csv_path in sorted(run.run_dir.glob("interest_over_time_g*.csv")):
        group = csv_path.stem.rsplit("_", 1)[-1]
        df = spark.read.option("header", True).option("inferSchema", False).csv(csv_path.as_posix())
        kws = [c for c in df.columns if c not in ("date", "isPartial")]
        if not kws:
            continue
        stack = "stack({n}, {pairs}) as (keyword, interest)".format(
            n=len(kws), pairs=", ".join(f"'{k}', `{k}`" for k in kws))
        frames.append(df.select(
            F.lit(group).alias("trend_group"),
            F.to_date("date").alias("trend_date"),
            (F.lower(F.col("isPartial")) == "true").alias("is_partial"),
            F.expr(stack),
        ))
    if not frames:
        raise FileNotFoundError(f"Run {run.run_id} không có interest_over_time_g*.csv")
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out.select(
        "trend_group", "keyword", "trend_date",
        F.col("interest").cast("int").alias("interest"), "is_partial",
        F.lit(run.run_id).alias("source_run_id"),
    ).filter(F.col("trend_date").isNotNull() & F.col("interest").isNotNull())


# --------------------------------------------------------------------------- Gold
def category_trend_dim(spark: SparkSession, trend: DataFrame) -> DataFrame:
    """avg_trend_interest theo category = trung bình interest (bỏ ngày is_partial) của nhóm keyword."""
    rows = [(g, c) for g, cats in GROUP_TO_CATS.items() for c in cats]
    mapping = spark.createDataFrame(rows, "trend_group string, category_id int")
    agg = (trend.filter(~F.col("is_partial")).groupBy("trend_group")
           .agg(F.round(F.avg("interest"), 4).alias("avg_trend_interest")))
    return mapping.join(agg, "trend_group", "left").select("category_id", "avg_trend_interest")


def build_gold(spark: SparkSession, silver: DataFrame, trend: DataFrame) -> tuple[DataFrame, DataFrame]:
    dim = category_trend_dim(spark, trend)
    # Left join theo category_id (dim có ≤ 1 dòng / category → không nhân dòng); thiếu trend → quality gate bắt
    scored = (
        silver.join(F.broadcast(dim), "category_id", "left")
        .withColumn("sold_score", F.round(F.least(F.lit(40.0), F.log1p("quantity_sold") * 5.0), 4))
        .withColumn("rating_score", F.round(F.col("rating_average") * 4.0, 4))
        .withColumn("discount_score", F.round(F.least(F.lit(15.0), F.col("discount_rate") * 0.3), 4))
        .withColumn("trend_boost", F.round(F.col("avg_trend_interest") * 0.25, 4))
        .withColumn("trend_score", F.round(
            F.col("sold_score") + F.col("rating_score") + F.col("discount_score") + F.col("trend_boost"), 4))
    )
    label = F.lit("COLD")
    for name, thr in reversed(LABEL_THRESHOLDS):
        label = F.when(F.col("trend_score") >= thr, F.lit(name)).otherwise(label)
    product = scored.withColumn("affiliate_label", label).withColumn(
        "gmv_proxy_vnd", F.col("price_vnd") * F.col("quantity_sold"))
    product = product.select(*[c for c, _ in GOLD_PRODUCT_COLUMNS])

    summary = (
        product.groupBy("snapshot_date", "category_id", "category_name", "affiliate_label")
        .agg(
            F.count("*").alias("item_count"),
            F.sum("quantity_sold").alias("total_sold"),
            F.sum("gmv_proxy_vnd").alias("gmv_proxy_vnd"),
            F.round(F.avg("trend_score"), 4).alias("avg_trend_score"),
        )
        .select(*[c for c, _ in GOLD_SUMMARY_COLUMNS])
    )
    return product, summary


# --------------------------------------------------------------------------- helpers
def schema_of(df: DataFrame) -> list[tuple[str, str]]:
    return [(f.name, f.dataType.simpleString()) for f in df.schema.fields]


def logical_checksum(df: DataFrame, key_cols: list[str], exclude: tuple[str, ...] = ()) -> str:
    """SHA-256 của nội dung logic (sắp theo khóa) – không phụ thuộc số file/thứ tự file Parquet."""
    cols = [c for c in df.columns if c not in exclude]
    rows = df.select(*cols).orderBy(*key_cols).collect()
    payload = json.dumps([[str(v) for v in r] for r in rows], ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def data_files(path: Path) -> list[Path]:
    return [p for p in path.rglob("*") if p.is_file() and not p.name.startswith(("_", ".")) and p.suffix != ".crc"]
