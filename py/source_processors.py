"""
source_processors.py

各数据源"原始文件 -> 规整 parquet"的转换逻辑。

BaseSourceProcessor 收拢了标准 faostat 结构的默认实现，以及固定不变的收尾流程
(清洗列名 -> 转 Utf8 -> 追加溯源列 -> 落盘 parquet)。结构特殊的数据源只需要
继承并覆盖 read_and_transform()，其余步骤直接复用。

AFS_SOURCE_PROCESSORS 是一个 afs_source_code -> processor 类 的映射，交给
source_pipeline.SourcePipeline 使用。用 defaultdict 提供"未注册的数据源默认
使用 BaseSourceProcessor"的行为，这样 source_pipeline.py 完全不需要 import
或者知道 BaseSourceProcessor 的存在——默认值逻辑留在这一侧。
"""

import logging
import os
import re
import zipfile
from collections import defaultdict
from typing import Dict, List, Optional, Type

import country_converter as coco
import polars as pl
from slugify import slugify


class BaseSourceProcessor:
    """所有 processor 的基类。默认 read_and_transform() 按标准 faostat 结构读取，
    特殊数据源继承这个类并只覆盖 read_and_transform() 即可，其余步骤直接复用。"""

    def __init__(self, raw_file_path: str, local_folder: str, afs_source_code: str, afs_src_lst: Dict[str, str]):
        self.raw_file_path = raw_file_path
        self.local_folder = local_folder
        self.afs_source_code = afs_source_code
        self.afs_src_lst = afs_src_lst
        self.input_path: Optional[str] = None  # resolve_input_path() 之后才有值

    def resolve_input_path(self) -> str:
        """如果下载的文件是 zip，解压后返回解压目录；否则直接返回原始文件路径。
        两种情况的返回值最终都会传给 read_and_transform()。"""
        if not zipfile.is_zipfile(self.raw_file_path):
            print(f"📄 非 ZIP 文件，直接使用原始文件: {self.raw_file_path}")
            self.input_path = self.raw_file_path
            return self.input_path

        dest_folder = os.path.join(self.local_folder, "unzipped")
        if os.path.exists(dest_folder) and os.listdir(dest_folder):
            print(f"📂 本地解压目录已存在，跳过解压: {dest_folder}")
            self.input_path = dest_folder
            return self.input_path

        os.makedirs(dest_folder, exist_ok=True)
        with zipfile.ZipFile(self.raw_file_path, "r") as zip_ref:
            zip_ref.extractall(dest_folder)

        self.input_path = dest_folder
        return self.input_path

    NORMALIZED_CSV_SUFFIX = "E_All_Data_(Normalized).csv"

    @classmethod
    def _find_target_csv(cls, input_path: str) -> str:
        """确定要读取的 csv：
        - input_path 本身是文件（非 zip）：直接返回；
        - 解压目录下只有一个 csv：直接用它，不要求标准命名；
        - 解压目录下有多个 csv：找标准 faostat 命名的 *E_All_Data_(Normalized).csv。
        """
        if not os.path.isdir(input_path):
            return input_path

        csv_files = sorted(f for f in os.listdir(input_path) if f.lower().endswith(".csv"))
        if not csv_files:
            raise FileNotFoundError(f"在 {input_path} 中未找到任何 csv 文件")
        if len(csv_files) == 1:
            print(f"📄 解压目录下只有一个 csv，直接使用: {csv_files[0]}")
            return os.path.join(input_path, csv_files[0])

        normalized = [f for f in csv_files if f.endswith(cls.NORMALIZED_CSV_SUFFIX)]
        if not normalized:
            raise FileNotFoundError(
                f"在 {input_path} 中找到多个 csv，但没有标准命名的 *{cls.NORMALIZED_CSV_SUFFIX}: {csv_files}"
            )
        if len(normalized) > 1:
            print(f"⚠️ 找到多个标准命名的 csv，使用第一个: {normalized}")
        return os.path.join(input_path, normalized[0])

    def read_and_transform(self, input_path: str) -> pl.LazyFrame:
        """默认实现：只有一个 csv 直接读；多个 csv 时按 faostat 标准命名挑选。
        特殊数据源在子类里覆盖这个方法。"""
        target_path = self._find_target_csv(input_path)
        return pl.scan_csv(target_path, infer_schema=False)

    @staticmethod
    def clean_column_names(cols: List[str]) -> List[str]:
        seen: Dict[str, int] = {}
        cleaned = []
        for i, col in enumerate(cols):
            clean_name = str(col).replace("\x00", "").strip() if col else ""
            slugged = slugify(clean_name, separator="_") or f"unnamed_{i}"
            if slugged in seen:
                seen[slugged] += 1
                final_name = f"{slugged}_{seen[slugged]}"
            else:
                seen[slugged] = 0
                final_name = slugged
            cleaned.append(final_name)
        return cleaned

    def finalize_to_parquet(self, lazy_df: pl.LazyFrame) -> str:
        """固定收尾逻辑，不建议子类覆盖：清洗列名 -> 全部转 Utf8 -> 追加溯源列 -> 落盘 parquet"""
        if lazy_df is None:
            raise RuntimeError(f"read_and_transform 未返回有效的 LazyFrame: {self.afs_source_code}")

        output_parquet_path = os.path.join(self.local_folder, f"{self.afs_source_code}.parquet")

        orig_cols = lazy_df.collect_schema().names()
        rename_dict = dict(zip(orig_cols, self.clean_column_names(orig_cols)))
        lazy_df = lazy_df.rename(rename_dict).select(pl.all().cast(pl.Utf8))

        # 统一附加溯源列（如果 read_and_transform 已经加过同名列，这里会覆盖，保证最终口径一致）
        for col_name, col_value in self.afs_src_lst.items():
            lazy_df = lazy_df.with_columns(pl.lit(col_value).alias(col_name))

        lazy_df.sink_parquet(output_parquet_path)
        print(f"✅ 已成功转换为 Parquet: {output_parquet_path}")
        return output_parquet_path

    def process(self) -> str:
        """模板方法：解压判断 -> 读取转换 -> 收尾落 parquet，返回最终 parquet 路径"""
        input_path = self.resolve_input_path()
        lazy_df = self.read_and_transform(input_path)
        return self.finalize_to_parquet(lazy_df)


# ----------------------------------------------------------------------
# 特殊数据源的 Processor
#
# 大部分数据源直接用 BaseSourceProcessor 的默认实现就够了。少数结构特殊的
# 数据源写一个子类，只覆盖 read_and_transform()：
# ----------------------------------------------------------------------
class WbWdiProcessor(BaseSourceProcessor):
    """World Bank WDI 数据源。

    这一版的两个关键点:

    1. 主表 unpivot 成长表后,立刻过滤掉 Value 为空的行。WDI 数据矩阵本身
       很稀疏,这一步能显著减少行数,而行数直接决定了后面四次 join 的成本——
       行数减半,join 的内存开销大致也跟着减半。

    2. WDISeries.csv 要保留哪些列,直接硬编码成 SERIES_COLUMNS_TO_KEEP。
       列名是固定的,没必要在运行时动态判断,写死列表更清晰也方便审查。
       原则是"只排除真正跟主表重复的信息":逐列核对下来,只有
       "Indicator Name" 与主表完全重复,其余(哪怕是长文本字段)主表里
       都没有对应信息,予以保留。WDIcountry-series.csv / WDIseries-time.csv /
       WDIfootnote.csv 三张表本身没有冗余列,原样全部保留。
    """

    ID_VARS = ["Country Name", "Country Code", "Indicator Name", "Indicator Code"]

    # WDISeries.csv 的列名固定,直接写死要保留哪些列,比运行时动态判断更直观。
    # 只有 "Indicator Name" 因为和主表重复被排除,其余全部保留。
    SERIES_COLUMNS_TO_KEEP = [
        "Series Code",  # join key,join 完会被 _left_join_lookup 当冗余 key 丢弃
        "Topic",
        # "Indicator Name",  # 与主表的 Indicator Name 完全重复,不保留
        # "Short definition", # 这个列是空的
        "Long definition",
        "Unit of measure",
        "Periodicity",
        "Base Period",
        "Other notes",
        "Aggregation method",
        "Limitations and exceptions",
        # "Notes from original source", # 这个列是空的
        # "General comments", # 这个列是空的
        "Source",
        "Statistical concept and methodology",
        "Development relevance",
        # "Related source links", # 这个列是空的
        # "Other web links", # 这个列是空的
        # "Related indicators", # 这个列是空的
        # "License Type", # 不需要
    ]

    def read_and_transform(self, input_path: str) -> pl.LazyFrame:
        lf_main = self._read_main(input_path)
        lf_main = self._merge_series(lf_main, input_path)
        lf_main = self._merge_country_series(lf_main, input_path)
        lf_main = self._merge_series_time(lf_main, input_path)
        lf_main = self._merge_footnote(lf_main, input_path)
        return lf_main

    # ---------- 主表:宽表转长表,并去掉空值行 ----------
    def _read_main(self, input_path: str) -> pl.LazyFrame:
        main_path = os.path.join(input_path, "WDICSV.csv")
        lf = pl.scan_csv(main_path, infer_schema=False, low_memory=True)

        all_cols = lf.collect_schema().names()
        year_cols = [c for c in all_cols if c not in self.ID_VARS]

        return (
            lf.unpivot(
                index=self.ID_VARS,
                on=year_cols,
                variable_name="wb_year",
                value_name="Value",
            )
            .filter(pl.col("Value").is_not_null())  # 空值年份直接丢弃,减少行数
            .with_columns((pl.lit("YR") + pl.col("wb_year")).alias("wb_year_code"))
        )

    # ---------- 小表统一读取入口:eager collect,按 key 去重,再转回 lazy ----------
    @staticmethod
    def _load_lookup(
        path: str,
        key_cols: List[str],
        select_cols: Optional[List[str]] = None,
    ) -> pl.LazyFrame:
        """体积小的 lookup csv 一次性读入内存,按 key 去重(防止 lookup 表本身
        有重复 key 导致 join 时行数爆炸),再转回 lazy 参与 join。"""
        lf = pl.scan_csv(path, infer_schema=False)
        if select_cols is not None:
            lf = lf.select(select_cols)

        df = lf.collect()
        n_before = df.height
        df = df.unique(subset=key_cols, keep="first", maintain_order=False)
        n_after = df.height
        if n_after < n_before:
            print(
                f"⚠️ {os.path.basename(path)} 按 {key_cols} 去重: "
                f"{n_before} -> {n_after} 行,说明该表存在重复 key,已保留第一条。"
            )
        return df.lazy()

    # ---------- 通用 join 工具 ----------
    def _left_join_lookup(
        self,
        lf_main: pl.LazyFrame,
        lf_lookup: pl.LazyFrame,
        on: List[tuple],
    ) -> pl.LazyFrame:
        """on: [(主表列名, lookup 表列名), ...]"""
        main_cols = set(lf_main.collect_schema().names())
        lookup_cols = lf_lookup.collect_schema().names()

        left_keys = [l for l, _ in on]
        right_keys = [r for _, r in on]

        keep_cols = [c for c in lookup_cols if c in right_keys or c not in main_cols]
        lf_lookup = lf_lookup.select(keep_cols)

        joined = lf_main.join(lf_lookup, left_on=left_keys, right_on=right_keys, how="left")

        redundant_keys = [r for l, r in on if r != l]
        joined = joined.drop([c for c in redundant_keys if c in joined.collect_schema().names()])
        return joined

    # ---------- 1. WDISeries.csv ----------
    def _merge_series(self, lf_main: pl.LazyFrame, input_path: str) -> pl.LazyFrame:
        path = os.path.join(input_path, "WDISeries.csv")
        lf_series = self._load_lookup(
            path, key_cols=["Series Code"], select_cols=self.SERIES_COLUMNS_TO_KEEP
        )
        return self._left_join_lookup(lf_main, lf_series, on=[("Indicator Code", "Series Code")])

    # ---------- 2. WDIcountry-series.csv ----------
    def _merge_country_series(self, lf_main: pl.LazyFrame, input_path: str) -> pl.LazyFrame:
        path = os.path.join(input_path, "WDIcountry-series.csv")
        lf = self._load_lookup(path, key_cols=["CountryCode", "SeriesCode"])
        lf = lf.rename({"DESCRIPTION": "NOTE_country_series"})
        return self._left_join_lookup(
            lf_main, lf, on=[("Country Code", "CountryCode"), ("Indicator Code", "SeriesCode")]
        )

    # ---------- 3. WDIseries-time.csv ----------
    def _merge_series_time(self, lf_main: pl.LazyFrame, input_path: str) -> pl.LazyFrame:
        path = os.path.join(input_path, "WDIseries-time.csv")
        lf = self._load_lookup(path, key_cols=["SeriesCode", "Year"])
        lf = lf.rename({"DESCRIPTION": "NOTE_series_time"})
        return self._left_join_lookup(
            lf_main, lf, on=[("Indicator Code", "SeriesCode"), ("wb_year_code", "Year")]
        )

    # ---------- 4. WDIfootnote.csv ----------
    def _merge_footnote(self, lf_main: pl.LazyFrame, input_path: str) -> pl.LazyFrame:
        path = os.path.join(input_path, "WDIfootnote.csv")
        lf = self._load_lookup(path, key_cols=["CountryCode", "SeriesCode", "Year"])
        lf = lf.rename({"DESCRIPTION": "NOTE_footnote"})
        return self._left_join_lookup(
            lf_main, lf,
            on=[
                ("Country Code", "CountryCode"),
                ("Indicator Code", "SeriesCode"),
                ("wb_year_code", "Year"),
            ],
        )


class AgIncentivesProcessor(BaseSourceProcessor):
    """Ag-Incentives 数据源。

    文件查找规则（递归查找，不依赖具体的子文件夹名）：
      - 解压后（含子目录）只有一个文件：直接使用，不检查文件名，只要求是 .csv；
      - 有多个文件：只使用文件名恰好为 TARGET_FILENAME 的那个
        （例如 unzipped/2025/ 下有三个文件时，只用 Aggregated_NRA 2025.csv）。
    读取方式与默认 faostat 结构相同（全部按字符串读入，不做额外处理）。

    注：源文件中 Year / REGIONFAOCODE 等整数代码列本身就带 ".0"（如 2005.0），
    这里统一去掉：除数值列（VALUE_COLUMNS）外，所有形如 "2005.0" 的值都改成 "2005"。
    非整数（如 "12.5"）和非数字的值不受影响。数值列保持原始字符串不动。
    多文件情况下，数据更新年份后（如 Aggregated_NRA 2026.csv），需要同步修改 TARGET_FILENAME。
    """

    TARGET_FILENAME = "Aggregated_NRA 2025.csv"

    # 数值列，不做 ".0" 处理；按小写比较，不依赖源文件列名的大小写
    VALUE_COLUMNS = {"support_usd", "relevantvalueproduction", "nra"}

    def read_and_transform(self, input_path: str) -> pl.LazyFrame:
        return self._strip_integer_suffix(pl.scan_csv(self._find_file(input_path), infer_schema=False))

    def _strip_integer_suffix(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """非数值列：把 "2005.0" 这类整数值末尾的 ".0" 去掉。"""
        code_cols = [
            c for c in lf.collect_schema().names()
            if c.strip().lower() not in self.VALUE_COLUMNS
        ]
        return lf.with_columns(
            pl.col(code_cols).str.replace(r"^\s*(-?\d+)\.0+\s*$", "${1}")
        )

    def _find_file(self, input_path: str) -> str:
        if not os.path.isdir(input_path):
            # 下载下来的不是 zip，直接给的就是文件：原样使用，但要求是 csv
            return self._require_csv(input_path)

        # 递归列出所有文件；跳过隐藏文件（如 .DS_Store）和 macOS 打包产生的 __MACOSX 目录
        all_files = [
            os.path.join(root, f)
            for root, _, files in os.walk(input_path)
            if "__MACOSX" not in root.split(os.sep)
            for f in files
            if not f.startswith(".")
        ]

        if len(all_files) == 1:
            print(f"📄 解压目录下只有一个文件，直接使用: {all_files[0]}")
            return self._require_csv(all_files[0])

        matches = [p for p in all_files if os.path.basename(p) == self.TARGET_FILENAME]

        if not matches:
            raise FileNotFoundError(
                f"在 {input_path} 及其子目录中未找到 {self.TARGET_FILENAME}，"
                f"现有文件: {[os.path.relpath(p, input_path) for p in all_files]}"
            )
        if len(matches) > 1:
            raise RuntimeError(f"找到多个 {self.TARGET_FILENAME}，无法确定使用哪个: {matches}")

        print(f"📄 使用文件: {matches[0]}")
        return matches[0]

    @staticmethod
    def _require_csv(path: str) -> str:
        if not path.lower().endswith(".csv"):
            raise ValueError(f"期望 .csv 文件，实际是: {path}")
        return path


class FishstatGlobalProductionProcessor(BaseSourceProcessor):
    """FAO FishStat Global Production。

    zip 解压后文件直接在目录下，只用其中三个：
      - GLOBAL_PRODUCTION_raw_data (without aggregates).csv   主表
      - GLOBAL_PRODUCTION_SPECIES_ATTRIBUTES.csv              按 SPECIES 关联
      - GLOBAL_PRODUCTION_WATER_AREA_ATTRIBUTES.csv           按 WATER_AREA 关联

    species 属性表里的 "Species"（物种名称）列会先改名为 species_name。
    原因：属性表里同时有 "SPECIES"（join key）和 "Species"（名称），区分大小写时是
    两列，但 finalize_to_parquet 里 slugify 之后都会变成 "species"，
    会被自动改成 species / species_1，含义不清；提前改名可以避免。
    """

    MAIN_FILE = "GLOBAL_PRODUCTION_raw_data (without aggregates).csv"
    SPECIES_FILE = "GLOBAL_PRODUCTION_SPECIES_ATTRIBUTES.csv"
    WATER_AREA_FILE = "GLOBAL_PRODUCTION_WATER_AREA_ATTRIBUTES.csv"

    SPECIES_KEY = "SPECIES"
    WATER_AREA_KEY = "WATER_AREA"

    # 属性表里需要改名的列：{旧名: 新名}
    SPECIES_RENAME = {"Species": "species_name"}

    # 水域属性表里需要去掉的列
    WATER_AREA_DROP = ["Fishing Area"]

    def read_and_transform(self, input_path: str) -> pl.LazyFrame:
        lf = pl.scan_csv(self._file(input_path, self.MAIN_FILE), infer_schema=False)
        self._require_column(lf.collect_schema().names(), self.SPECIES_KEY, self.MAIN_FILE)
        self._require_column(lf.collect_schema().names(), self.WATER_AREA_KEY, self.MAIN_FILE)

        lf_species = self._load_lookup(
            self._file(input_path, self.SPECIES_FILE),
            key=self.SPECIES_KEY,
            rename=self.SPECIES_RENAME,
        )
        lf = self._left_join_lookup(lf, lf_species, key=self.SPECIES_KEY, name=self.SPECIES_FILE)

        lf_water = self._load_lookup(
            self._file(input_path, self.WATER_AREA_FILE),
            key=self.WATER_AREA_KEY,
            drop=self.WATER_AREA_DROP,
        )
        lf = self._left_join_lookup(lf, lf_water, key=self.WATER_AREA_KEY, name=self.WATER_AREA_FILE)

        return lf

    # ------------------------------------------------------------------
    @staticmethod
    def _file(input_path: str, filename: str) -> str:
        path = os.path.join(input_path, filename)
        if not os.path.exists(path):
            raise FileNotFoundError(f"在 {input_path} 中未找到 {filename}，目录内容: {os.listdir(input_path)}")
        return path

    @staticmethod
    def _require_column(columns, column: str, filename: str) -> None:
        if column not in columns:
            raise KeyError(f"{filename} 中未找到列 '{column}'，现有列: {list(columns)}")

    def _load_lookup(
        self,
        path: str,
        key: str,
        rename: Optional[Dict[str, str]] = None,
        drop: Optional[List[str]] = None,
    ) -> pl.LazyFrame:
        """读入属性表（体积小，直接 eager 读取）：先改名、去掉不需要的列，再按 key 去重，
        防止属性表自身有重复 key 导致 left join 后主表行数膨胀。"""
        df = pl.read_csv(path, infer_schema=False)
        filename = os.path.basename(path)

        if rename:
            for old in rename:
                self._require_column(df.columns, old, filename)
            df = df.rename(rename)

        if drop:
            for col in drop:
                self._require_column(df.columns, col, filename)
            df = df.drop(drop)

        self._require_column(df.columns, key, filename)

        n_before = df.height
        df = df.unique(subset=[key], keep="first", maintain_order=True)
        if df.height < n_before:
            print(f"⚠️ {filename} 按 '{key}' 去重: {n_before} -> {df.height} 行，该表存在重复 key，已保留第一条。")
        return df.lazy()

    @staticmethod
    def _left_join_lookup(
        lf_main: pl.LazyFrame, lf_lookup: pl.LazyFrame, key: str, name: str
    ) -> pl.LazyFrame:
        """按同名 key left join。属性表中与主表重名的非 key 列会被丢弃（以主表为准），并打印提示。"""
        main_cols = set(lf_main.collect_schema().names())
        lookup_cols = lf_lookup.collect_schema().names()

        dropped = [c for c in lookup_cols if c != key and c in main_cols]
        if dropped:
            print(f"ℹ️ {name} 中与主表重名的列已忽略: {dropped}")

        keep_cols = [c for c in lookup_cols if c == key or c not in main_cols]
        return lf_main.join(lf_lookup.select(keep_cols), on=key, how="left")


class FishstatProcessedProcessor(FishstatGlobalProductionProcessor):
    """FAO FishStat Aquatic Processed Production。

    zip 解压后文件直接在目录下，只用其中两个：
      - AQUATIC_PROCESSED_PRODUCTION_raw_data (without aggregates).csv   主表
      - AQUATIC_PROCESSED_PRODUCTION_PRODUCT_ATTRIBUTES.csv              按 PRODUCT 关联

    文件检查、属性表去重、left join 等工具方法直接复用 FishstatGlobalProductionProcessor。
    """

    MAIN_FILE = "AQUATIC_PROCESSED_PRODUCTION_raw_data (without aggregates).csv"
    PRODUCT_FILE = "AQUATIC_PROCESSED_PRODUCTION_PRODUCT_ATTRIBUTES.csv"

    PRODUCT_KEY = "PRODUCT"

    # 属性表里需要改名的列：{旧名: 新名}。
    # 如果属性表里同时有 "PRODUCT"（key）和 "Product"（名称），slugify 后会撞名成
    # product / product_1，可以在这里改成 {"Product": "product_name"}。
    PRODUCT_RENAME: Dict[str, str] = {}

    # 属性表里需要去掉的列
    PRODUCT_DROP: List[str] = []

    def read_and_transform(self, input_path: str) -> pl.LazyFrame:
        lf = pl.scan_csv(self._file(input_path, self.MAIN_FILE), infer_schema=False)
        self._require_column(lf.collect_schema().names(), self.PRODUCT_KEY, self.MAIN_FILE)

        lf_product = self._load_lookup(
            self._file(input_path, self.PRODUCT_FILE),
            key=self.PRODUCT_KEY,
            rename=self.PRODUCT_RENAME or None,
            drop=self.PRODUCT_DROP or None,
        )
        return self._left_join_lookup(lf, lf_product, key=self.PRODUCT_KEY, name=self.PRODUCT_FILE)


class ScpHatNationalProcessor(BaseSourceProcessor):
    """SCP-HAT national data（national-data-export.csv）。

    原始文件是宽表：Country/Region | Indicator | Unit | 1990 | 1991 | ...
    1. 用正则识别 4 位数字的年份列，unpivot 成 year / value 长表，
       以后新增年份不需要改代码；value 为空的行直接丢弃。
    2. 用 country_converter 把 Country/Region 名称转成 M49 码，存进 ref_m49_code（3 位补零）。
       - 先查 REGION_M49 里的 M49 标准区域名（精确匹配，不区分大小写），
         因为 coco 的正则会把 "Southern Africa" 误认成 South Africa。
       - 其余名称交给 coco 转成 ISO3，再用 coco 自带对照表查 UNcode。
         不直接 to="UNcode"：Kosovo / Taiwan 这类没有 M49 码的名字会让 coco 报错。
       - 匹配不上的保持 NULL，并打印出来，方便补进 REGION_M49。
    """

    TARGET_FILENAME = "national-data-export.csv"

    AREA_COL = "Country/Region"
    YEAR_COL = "year"
    VALUE_COL = "value"
    M49_COL = "ref_m49_code"

    YEAR_PATTERN = re.compile(r"^\d{4}$")

    # M49 标准区域：名称 -> 代码。匹配时去首尾空格、不区分大小写。
    # 注："Micronesia" 既是 M49 区域（057）也是国家（583），国家级数据里大概率指国家，故不放这里。
    # 数据里如果出现其它区域名（或非 M49 的自定义区域想手动指定代码），在这里追加即可。
    REGION_M49: Dict[str, str] = {
        "World": "001",
        "Africa": "002",
        "Northern Africa": "015",
        "Sub-Saharan Africa": "202",
        "Eastern Africa": "014",
        "Middle Africa": "017",
        "Southern Africa": "018",
        "Western Africa": "011",
        "Americas": "019",
        "Latin America and the Caribbean": "419",
        "Caribbean": "029",
        "Central America": "013",
        "South America": "005",
        "Northern America": "021",
        "Asia": "142",
        "Central Asia": "143",
        "Eastern Asia": "030",
        "South-eastern Asia": "035",
        "Southern Asia": "034",
        "Western Asia": "145",
        "Europe": "150",
        "Eastern Europe": "151",
        "Northern Europe": "154",
        "Southern Europe": "039",
        "Western Europe": "155",
        "Oceania": "009",
        "Australia and New Zealand": "053",
        "Melanesia": "054",
        "Polynesia": "061",
    }

    def read_and_transform(self, input_path: str) -> pl.LazyFrame:
        csv_path = self._find_target_csv(input_path)
        lf = pl.scan_csv(csv_path, infer_schema=False)
        cols = lf.collect_schema().names()

        if self.AREA_COL not in cols:
            raise KeyError(f"{os.path.basename(csv_path)} 中未找到列 '{self.AREA_COL}'，现有列: {cols}")

        year_cols = [c for c in cols if self.YEAR_PATTERN.fullmatch(c.strip())]
        if not year_cols:
            raise ValueError(f"{os.path.basename(csv_path)} 中未识别到年份列（4 位数字），现有列: {cols}")
        id_cols = [c for c in cols if c not in year_cols]
        print(f"📅 识别到 {len(year_cols)} 个年份列: {year_cols[0]} ~ {year_cols[-1]}，标识列: {id_cols}")

        # 名称 -> M49 对照表（只对去重后的名称做一次转换）
        names = lf.select(pl.col(self.AREA_COL).unique()).collect()[self.AREA_COL].to_list()
        df_m49 = self._build_m49_mapping(names)

        lf_long = (
            lf.unpivot(index=id_cols, on=year_cols, variable_name=self.YEAR_COL, value_name=self.VALUE_COL)
            .with_columns(pl.col(self.YEAR_COL).str.strip_chars())
            .filter(pl.col(self.VALUE_COL).str.strip_chars().fill_null("") != "")
        )
        return lf_long.join(df_m49.lazy(), on=self.AREA_COL, how="left")

    # ------------------------------------------------------------------
    def _find_target_csv(self, input_path: str) -> str:
        """非 zip 时 input_path 就是 csv 本身；万一以后变成 zip，按文件名在解压目录里找。"""
        if not os.path.isdir(input_path):
            return input_path
        path = os.path.join(input_path, self.TARGET_FILENAME)
        if os.path.exists(path):
            return path
        return super()._find_target_csv(input_path)

    def _build_m49_mapping(self, names: List[Optional[str]]) -> pl.DataFrame:
        """返回两列 DataFrame：AREA_COL（原始名称）, M49_COL（3 位字符串或 NULL）。"""
        region_lookup = {k.strip().casefold(): v for k, v in self.REGION_M49.items()}
        mapping: Dict[str, Optional[str]] = {}
        to_coco: List[str] = []

        for name in names:
            if name is None or not name.strip():
                continue
            code = region_lookup.get(name.strip().casefold())
            if code:
                mapping[name] = code
            else:
                to_coco.append(name)

        if to_coco:
            # coco 匹配不上时会刷大量 warning，这里只保留错误；未匹配的名称下面统一打印
            logging.getLogger("country_converter").setLevel(logging.ERROR)
            cc = coco.CountryConverter()

            un = cc.data[["ISO3", "UNcode"]].dropna()
            iso3_to_m49 = {iso3: f"{int(u):03d}" for iso3, u in zip(un["ISO3"], un["UNcode"])}

            iso3_list = cc.convert(names=[n.strip() for n in to_coco], src="regex", to="ISO3", not_found=None)
            if not isinstance(iso3_list, list) or len(to_coco) == 1:
                iso3_list = [iso3_list]

            for name, iso3 in zip(to_coco, iso3_list):
                # not_found=None 时 coco 原样返回输入；多重匹配时返回 list，都视为匹配失败
                mapping[name] = iso3_to_m49.get(iso3) if isinstance(iso3, str) else None

        unmatched = sorted(n for n, c in mapping.items() if c is None)
        print(f"🌍 M49 匹配: {len(mapping) - len(unmatched)}/{len(mapping)} 个名称成功")
        if unmatched:
            print(f"⚠️ 以下名称未匹配到 M49，ref_m49_code 为 NULL（如需要可补进 REGION_M49）: {unmatched}")

        return pl.DataFrame(
            {self.AREA_COL: list(mapping.keys()), self.M49_COL: list(mapping.values())},
            schema={self.AREA_COL: pl.Utf8, self.M49_COL: pl.Utf8},
        )


class IlostatProcessor(ScpHatNationalProcessor):
    """ILOSTAT 指标（ilostat_emp_dwap_rt / ilostat_emp_xtru_rt / ilostat_emp_xtru_nb 共用）。

    下载的是 zip，解压后是长表 csv（ref_area.label | indicator.label | sex.label | ... | time | obs_value）。
    只新增一列 ref_area.m49code：把 ref_area.label（国家/区域名称）转成 3 位 M49 码。
    - 名称 -> M49 复用 ScpHatNationalProcessor._build_m49_mapping
      （REGION_M49 精确匹配 -> coco 转 ISO3 -> 查 UNcode；匹配不上为 NULL 并打印）。
    - 额外规则：ILOSTAT 的聚合区域常写成 "Africa: Northern Africa"、"World: Low income"
      这种带冒号的形式，是 ILO 自己的分组口径，不等同 M49 区域，且交给 coco 正则容易误匹配，
      所以直接置 NULL，不参与转换。
    注：finalize_to_parquet 会 slugify 列名，落盘后两列分别是 ref_area_label / ref_area_m49code。
    """

    AREA_COL = "ref_area.label"
    M49_COL = "ref_area.m49code"

    def read_and_transform(self, input_path: str) -> pl.LazyFrame:
        lfs = []
        for csv_path in self._find_target_csvs(input_path):
            lf = pl.scan_csv(csv_path, infer_schema=False)
            cols = lf.collect_schema().names()

            # 防御：个别导出文件首列带 UTF-8 BOM
            renames = {c: c.lstrip("﻿").strip() for c in cols if c != c.lstrip("﻿").strip()}
            if renames:
                lf = lf.rename(renames)
                cols = lf.collect_schema().names()

            if self.AREA_COL not in cols:
                print(f"⏭️ {os.path.basename(csv_path)} 中没有列 '{self.AREA_COL}'，跳过。现有列: {cols}")
                continue
            print(f"📄 读取: {csv_path}")
            lfs.append(lf)

        if not lfs:
            raise KeyError(f"{input_path} 下没有任何包含 '{self.AREA_COL}' 列的 csv")
        lf = lfs[0] if len(lfs) == 1 else pl.concat(lfs, how="diagonal")

        # 名称 -> M49 对照表（只对去重后的名称做一次转换）
        names = lf.select(pl.col(self.AREA_COL).unique()).collect()[self.AREA_COL].to_list()
        df_m49 = self._build_m49_mapping(names)
        return lf.join(df_m49.lazy(), on=self.AREA_COL, how="left")

    # ------------------------------------------------------------------
    def _find_target_csvs(self, input_path: str) -> List[str]:
        """非 zip 时 input_path 就是 csv 本身；zip 时递归找解压目录下所有 csv（忽略 __MACOSX）。"""
        if not os.path.isdir(input_path):
            return [input_path]
        csv_paths = []
        for root, dirs, files in os.walk(input_path):
            dirs[:] = [d for d in dirs if d != "__MACOSX"]
            csv_paths += [os.path.join(root, f) for f in files if f.lower().endswith(".csv")]
        if not csv_paths:
            raise FileNotFoundError(f"在 {input_path} 中未找到任何 csv 文件")
        return sorted(csv_paths)

    def _build_m49_mapping(self, names: List[Optional[str]]) -> pl.DataFrame:
        """带冒号的 ILO 聚合区域直接置 NULL，其余交给父类转换。"""
        ilo_aggregates = sorted(n for n in names if n and ":" in n)
        plain = [n for n in names if not (n and ":" in n)]

        df = super()._build_m49_mapping(plain)
        if ilo_aggregates:
            print(f"ℹ️ 以下为 ILO 自定义聚合区域，{self.M49_COL} 置 NULL: {ilo_aggregates}")
            df = pl.concat([
                df,
                pl.DataFrame(
                    {self.AREA_COL: ilo_aggregates, self.M49_COL: [None] * len(ilo_aggregates)},
                    schema={self.AREA_COL: pl.Utf8, self.M49_COL: pl.Utf8},
                ),
            ])
        return df


# ----------------------------------------------------------------------
# 注册表：afs_source_code -> processor 类（不是实例）
#
# 用 defaultdict 提供"未注册的 afs_source_code 默认使用 BaseSourceProcessor"
# 的行为，这样 source_pipeline.py 只需要 processor_registry[code] 就能拿到
# 正确的类，完全不需要 import 或判断 BaseSourceProcessor。
#
# 以后有新的特殊结构数据集，写一个子类并在这里追加一行即可。
# ----------------------------------------------------------------------
AFS_SOURCE_PROCESSORS: Dict[str, Type[BaseSourceProcessor]] = defaultdict(
    lambda: BaseSourceProcessor,
    {
        "wb_wdi": WbWdiProcessor,
        "agincentives": AgIncentivesProcessor,
        "fao_fishstat_globalproduction": FishstatGlobalProductionProcessor,
        "fao_fishstat_processed": FishstatProcessedProcessor,
        "scp_hat_national": ScpHatNationalProcessor,
        "ilostat_emp_dwap_rt": IlostatProcessor,
        "ilostat_emp_xtru_rt": IlostatProcessor,
        "ilostat_emp_xtru_nb": IlostatProcessor,
    },
)
