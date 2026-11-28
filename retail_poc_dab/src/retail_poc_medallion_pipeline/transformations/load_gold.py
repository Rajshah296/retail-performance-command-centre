from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

target_schema = spark.conf.get("pipeline.gold_schema_param")
source_schema = spark.conf.get("pipeline.silver_schema_param")


# =============================================================================
# 1. HELPER FUNCTIONS
# =============================================================================
def to_date_key(col_name: str):
    """Converts a date/timestamp column into a standard integer date key (YYYYMMDD)."""
    return F.date_format(F.col(col_name), "yyyyMMdd").cast(IntegerType())


def to_time_key(col_name: str):
    """Converts a time string or timestamp into HHMMSS integer format."""
    return F.regexp_replace(F.col(col_name).cast("string"), r"[^0-9]", "")[
        :6
    ].cast(IntegerType())

def safe_date_key(col_name: str, min_year: int = 1900, max_year: int = 9999):
    """
    Safely converts a Timestamp/Date column into a Date Key (YYYYMMDD) as Integer.
    Handles NULLs and out-of-range dates gracefully.
    """
    date_col = F.to_date(F.col(col_name))
    
    return (
        F.when(
            date_col.isNull()
            | (F.year(date_col) < F.lit(min_year))
            | (F.year(date_col) > F.lit(max_year)),
            F.lit(-1) # Unknown / Out-of-bounds surrogate key
        )
        .otherwise(
            F.date_format(date_col, "yyyyMMdd").cast(IntegerType())
        )
    )


# =============================================================================
# 2. CONFORMED DIMENSIONS
# =============================================================================

# ===> GOLD_DIM_PRODUCTS <===

dp.create_streaming_table(
    name= f"{target_schema}.gold_dim_products_base",
    comment= "Internal SCD Type 2 base store managed by Auto CDC",
    table_properties= {
        "delta.columnMapping.mode": "name",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableTypeWidening": "true",
        "delta.checkpointPolicy": "v2",
        "delta.appendOnly": "false",
        "delta.enableChangeDataFeed": "true"
    },
    cluster_by=['product_id']
)

@dp.temporary_view(name="stg_products_cdc")
def stg_products_cdc():

    return (
        spark.readStream
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.silver_obt_order_items")
        .filter((F.col("product_id").isNotNull()) & (F.col("_change_type").isin(["insert", "update_postimage"])))
        .withColumn("order_timestamp", F.to_timestamp(F.concat_ws(" ", F.col("order_date"), F.col("order_time"))))
        .select(
            F.col("product_id"),
            F.col("product_name").alias("name"),
            F.col("product_brand").alias("brand"),
            F.col("product_discount_lw").alias("discount_lw"),
            F.col("product_discount_hg").alias("discount_hg"),
            F.col("product_launch_date").alias("launch_date"),
            F.col("product_type").alias("type"),
            F.col("product_category_name").alias("category"),
            F.col("product_subcategory_name").alias("subcategory"),
            F.col("order_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation")
        )
    )
    
dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_dim_products_base",
    source="stg_products_cdc",
    keys=["product_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "DELETE",
    stored_as_scd_type=2,
    except_column_list=["operation"],
    track_history_except_column_list=["change_timestamp"]
)

@dp.materialized_view(
    name=f"{target_schema}.gold_dim_products",
    comment="Final conformed SCD Type 2 product dimension with hash surrogate keys",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.checkpointPolicy": "v2",
        
    },
    cluster_by=["product_key", "type", "category", "subcategory"],
)
def gold_dim_products():
    real_products_df= (
        spark.read.table(f"{target_schema}.gold_dim_products_base")
        .select(
            F.concat(F.col("product_id"), F.date_format(F.col("__start_at"), "yyyyMMddHH")).cast(LongType()).alias("product_key"),
            # Natural / Business Key
            F.col("product_id"),
            # Attributes
            F.col("name"),
            F.col("brand"),
            F.col("discount_lw"),
            F.col("discount_hg"),
            F.col("launch_date"),
            F.col("type"),
            F.col("category"),
            F.col("subcategory"),
            # SCD2 Temporal Boundaries & Flags
            F.col("__start_at").alias("valid_from"),
            F.col("__end_at").alias("valid_to"),
            F.col("__end_at").isNull().alias("is_current"),
        )
    )

    dummy_df = spark.range(1).select(
        F.lit(-1).cast(LongType()).alias("product_key"),
        F.lit(-1).cast(LongType()).alias("product_id"),
        F.lit("unknown/unassigned").alias("name"),
        F.lit("unknown/unassigned").alias("brand"),
        F.lit(0.0).cast(DoubleType()).alias("discount_lw"),
        F.lit(0.0).cast(DoubleType()).alias("discount_hg"),
        F.to_date(F.lit("1900-01-01")).alias("launch_date"),
        F.lit("unknown/unassigned").alias("type"),
        F.lit("unknown/unassigned").alias("category"),
        F.lit("unknown/unassigned").alias("subcategory"),
        F.to_timestamp(F.lit("1900-01-01 00:00:00")).alias("valid_from"),
        F.to_timestamp(F.lit("9999-12-31 23:59:59")).alias("valid_to"),
        F.lit(True).cast(BooleanType()).alias("is_current"),
    )

    return real_products_df.unionByName(dummy_df)


# ===> GOLD_DIM_CUSTOMERS <===

dp.create_streaming_table(
    name=f"{target_schema}.gold_dim_customers_base",
    comment="Internal SCD Type 2 base store managed by Auto CDC",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
    },
    cluster_by= ["customer_id"]
)


# 2. Source Streaming View: Stream and clean incoming CDC changes from Silver
@dp.temporary_view(name="stg_customers_cdc")
def stg_customers_cdc():
    return (
        spark.readStream
        .option("readChangeFeed","true")
        .table(f"{source_schema}.silver_obt_order_items")
        .filter((F.col("customer_id").isNotNull()) & (F.col("_change_type").isin(["insert", "update_postimage"])))
        .withColumn("order_timestamp", F.to_timestamp(F.concat_ws(" ", F.col("order_date"), F.col("order_time"))))
        .select(
            # Business Key
            F.col("customer_id"),
            # Descriptive Attributes
            F.col("customer_signup_date").alias("signup_date"),
            F.col("customer_gender").alias("gender"),
            F.col("customer_age").alias("age"),
            F.when(
                F.col("customer_age_grp_lw").isNotNull()
                & F.col("customer_age_grp_hg").isNotNull(),
                F.concat(
                    F.col("customer_age_grp_lw"),
                    F.lit("-"),
                    F.col("customer_age_grp_hg"),
                ),
            )
            .otherwise(F.lit("Unknown"))
            .alias("age_grp"),
            F.col("customer_preferred_device").alias("preferred_device"),
            F.col("customer_preferred_payment_method").alias("preferred_payment_method"),
            F.col("customer_acquisition_channel").alias("acquisition_channel"),
            F.col("customer_segment").alias("segment"),
            F.col("customer_status").alias("status"),
            F.col("customer_loyalty_tier").alias("loyalty_tier"),
            F.col("customer_city").alias("city"),
            F.col("customer_state").alias("state"),
            F.col("customer_pincode_prefix").alias("pincode_prefix"),
            F.col("order_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation")
        )
    )


# 3. Auto CDC Flow Registration
dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_dim_customers_base",
    source="stg_customers_cdc",
    keys=["customer_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "DELETE",
    stored_as_scd_type=2,
    except_column_list= ["operation"],
    track_history_except_column_list=["change_timestamp"]
)

@dp.materialized_view(
    name=f"{target_schema}.gold_dim_customers",
    comment="Final conformed SCD Type 2 customer dimension with hash surrogate keys",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.checkpointPolicy":"v2",
    },
    cluster_by=["customer_key", "age", "city", "segment"],
)

def gold_dim_customers():
    real_customers_df= (
        spark.read.table(f"{target_schema}.gold_dim_customers_base")
        .select(
            
            F.concat(F.col("customer_id"), F.date_format(F.col("__start_at"), "yyyyMMddHH")).cast(LongType()).alias("customer_key"),
            # Natural / Business Key
            F.col("customer_id"),
            
            # Attributes

            F.col("signup_date"),
            F.col("gender"),
            F.col("age"),
            F.col("age_grp"),
            F.col("preferred_device"),
            F.col("preferred_payment_method"),
            F.col("acquisition_channel"),
            F.col("segment"),
            F.col("status"),
            F.col("loyalty_tier"),
            F.col("city"),
            F.col("state"),
            F.col("pincode_prefix"),

            # SCD2 Temporal Boundaries & Flags
            F.col("__start_at").alias("valid_from"),
            F.col("__end_at").alias("valid_to"),
            F.col("__end_at").isNull().alias("is_current"),
        )
    )

    dummy_df = spark.range(1).select(
            F.lit(-1).cast(LongType()).alias("customer_key"),
            F.lit(-1).cast(LongType()).alias("customer_id"),
            F.to_date(F.lit("1900-01-01")).alias("signup_date"),
            F.lit("unknown/unassigned").alias("gender"),
            F.lit(-1).cast(IntegerType()).alias("age"),
            F.lit("unknown/unassigned").alias("age_grp"),
            F.lit("unknown/unassigned").alias("preferred_device"),
            F.lit("unknown/unassigned").alias("preferred_payment_method"),
            F.lit("unknown/unassigned").alias("acquisition_channel"),
            F.lit("unknown/unassigned").alias("segment"),
            F.lit("unknown/unassigned").alias("status"),
            F.lit("bronze").alias("loyalty_tier"),
            F.lit("unknown/unassigned").alias("city"),
            F.lit("unknown/unassigned").alias("state"),
            F.lit("000").cast(StringType()).alias("pincode_prefix"),
            F.to_timestamp(F.lit("1900-01-01 00:00:00")).alias("valid_from"),
            F.to_timestamp(F.lit("9999-12-31 23:59:59")).alias("valid_to"),
            F.lit(True).cast(BooleanType()).alias("is_current")
    )

    return real_customers_df.unionByName(dummy_df)


# ===> MARKETING CAMPAIGNS DIMENSION (SCD TYPE 2) <===


dp.create_streaming_table(
    name=f"{target_schema}.gold_dim_marketing_campaigns_base",
    comment="Internal SCD Type 2 marketing campaign base store managed by Auto CDC",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
    },
    cluster_by=["campaign_id"]
)

@dp.temporary_view(
    name="stg_campaigns_cdc",
    comment="Logical streaming view for pre-CDC campaign projection",
)
def stg_campaigns_cdc():
    return (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.silver_campaigns")
        .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
        .select(
            F.col("campaign_id"),
            F.col("campaign_name").alias("name"),
            F.col("campaign_channel").alias("channel"),
            F.to_date(F.col("campaign_start_date")).alias("start_date"),
            F.to_date(F.col("campaign_end_date")).alias("end_date"),
            F.col("campaign_type").alias("type"),
            F.col("campaign_target_segment").alias("target_segment"),
            F.when(
                F.col("_change_type") == "insert",
                F.to_timestamp(F.col("campaign_start_date"))
            ).otherwise(
                F.greatest(
                    F.to_timestamp(F.col("campaign_start_date")), 
                    F.col("_commit_timestamp")
                )
            ).alias("change_timestamp"),
            F.col("_change_type").alias("operation"),
        )
    )

dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_dim_marketing_campaigns_base",
    source="stg_campaigns_cdc",
    keys=["campaign_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "DELETE",
    stored_as_scd_type=2,
    except_column_list=["operation"],
    track_history_except_column_list=["change_timestamp"],
)


@dp.materialized_view(
    name=f"{target_schema}.gold_dim_marketing_campaigns",
    comment="Final conformed SCD Type 2 marketing campaign dimension with surrogate keys",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
    },
    cluster_by=["campaign_key", "channel"],
)
def gold_dim_marketing_campaigns():
    base_df = spark.read.table(f"{target_schema}.gold_dim_marketing_campaigns_base")

    real_campaigns_df = base_df.select(
        F.concat(F.col("campaign_id"), F.date_format(F.col("__start_at"), "yyyyMMddHH")).cast(LongType()).alias("campaign_key"),
        F.col("campaign_id"),
        F.col("name"),
        F.col("channel"),
        F.col("start_date"),
        F.col("end_date"),
        F.col("type"),
        F.col("target_segment"),
        F.col("__start_at").alias("valid_from"),
        F.col("__end_at").alias("valid_to"),
        F.col("__end_at").isNull().alias("is_current"),
    )

    dummy_df = spark.range(1).select(
        F.lit(-1).cast(LongType()).alias("campaign_key"),
        F.lit(-1).cast(LongType()).alias("campaign_id"),
        F.lit("None / Organic").alias("name"),
        F.lit("direct/organic").alias("channel"),
        F.to_date(F.lit("1900-01-01")).alias("start_date"),
        F.to_date(F.lit("9999-12-31")).alias("end_date"),
        F.lit("organic").alias("type"),
        F.lit("all").alias("target_segment"),
        F.to_timestamp(F.lit("1900-01-01 00:00:00")).alias("valid_from"),
        F.to_timestamp(F.lit("9999-12-31 23:59:59")).alias("valid_to"),
        F.lit(True).cast(BooleanType()).alias("is_current"),
    )

    return real_campaigns_df.unionByName(dummy_df)

# ===> DATE DIMENSION <===

@dp.materialized_view(
    name=f"{target_schema}.gold_dim_date",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
    },
    cluster_by=["date_key", "indian_season", "festive_season_name"],
)
def gold_dim_date():
    """Generates an enriched date dimension with Indian retail calendar features."""
    start_date = "2020-01-01"
    end_date = "2030-12-31"

    date_spine = (
        spark.range(1)
        .select(
            F.explode(
                F.sequence(
                    F.to_date(F.lit(start_date)),
                    F.to_date(F.lit(end_date)),
                    F.expr("INTERVAL 1 DAY"),
                )
            ).alias("calendar_date")
        )
        .withColumn("date_key", to_date_key("calendar_date"))
        .withColumn("calendar_year", F.year("calendar_date"))
        .withColumn("calendar_month", F.month("calendar_date"))
        .withColumn("day_of_month", F.dayofmonth("calendar_date"))
        .withColumn(
            "week_of_month",
            F.ceil(
                (
                    F.dayofmonth("calendar_date")
                    + F.dayofweek(F.trunc("calendar_date", "month"))
                    - 1
                )
                / 7
            ),
        )
        .withColumn("day_of_week", F.dayofweek("calendar_date"))
        .withColumn(
            "day_of_week_name", F.date_format("calendar_date", "EEEE")
        )
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
        .withColumn(
            "is_salary_week",
            (F.dayofmonth("calendar_date") <= 7)
            | (F.dayofmonth("calendar_date") >= 28),
        )
        .withColumn(
            "is_month_end_slump",
            F.col("day_of_month").between(20, 27) & ~F.col("is_salary_week"),
        )
        .withColumn(
            "financial_year",
            F.when(
                F.col("calendar_month") >= 4,
                F.concat(
                    F.col("calendar_year"),
                    F.lit("-"),
                    F.col("calendar_year") + 1,
                ),
            ).otherwise(
                F.concat(
                    F.col("calendar_year") - 1,
                    F.lit("-"),
                    F.col("calendar_year"),
                )
            ),
        )
        .withColumn(
            "financial_quarter",
            F.when(F.col("calendar_month").isin(4, 5, 6), F.lit("Q1"))
            .when(F.col("calendar_month").isin(7, 8, 9), F.lit("Q2"))
            .when(F.col("calendar_month").isin(10, 11, 12), F.lit("Q3"))
            .otherwise(F.lit("Q4")),
        )
        .withColumn(
            "indian_season",
            F.when(F.col("calendar_month").isin(12, 1, 2), F.lit("Winter"))
            .when(F.col("calendar_month").isin(3, 4, 5), F.lit("Summer"))
            .when(F.col("calendar_month").isin(6, 7, 8, 9), F.lit("Monsoon"))
            .otherwise(F.lit("Post-Monsoon")),
        )
        .withColumn(
            "is_monsoon_logistics_risk_period",
            F.col("calendar_month").isin(6, 7, 8),
        )
        .withColumn(
            "is_national_holiday",
            (
                (F.col("calendar_month") == 1)
                & (F.col("day_of_month") == 26)  # Republic Day
            )
            | (
                (F.col("calendar_month") == 8)
                & (F.col("day_of_month") == 15)  # Independence Day
            )
            | (
                (F.col("calendar_month") == 10)
                & (F.col("day_of_month") == 2)  # Gandhi Jayanti
            ),
        )
        .withColumn(
            "is_major_festival_period",
            F.col("calendar_month").isin(10, 11),  # Diwali / Festive Peak
        )
        .withColumn(
            "is_flagship_sale_event",
            (F.col("calendar_month") == 10)
            & F.col("day_of_month").between(1, 15),
        )
        .withColumn(
            "festive_season_name",
            F.when(F.col("calendar_month").isin(10, 11), F.lit("Diwali Season"))
            .when(F.col("calendar_month") == 3, F.lit("Holi / Spring Sale"))
            .when(F.col("calendar_month") == 12, F.lit("Year-End Carnival"))
            .otherwise(F.lit("Regular")),
        )
        .withColumn("days_to_next_major_festival", F.lit(0))
    )

    dummy_date_df = spark.range(1).select(
        F.to_date(F.lit("1900-01-01")).alias("calendar_date"),
        F.lit(-1).cast(IntegerType()).alias("date_key"),
        F.lit(-1).cast(IntegerType()).alias("calendar_year"),
        F.lit(-1).cast(IntegerType()).alias("calendar_month"),
        F.lit(-1).cast(IntegerType()).alias("day_of_month"),
        F.lit(-1).cast(LongType()).alias("week_of_month"),
        F.lit(-1).cast(IntegerType()).alias("day_of_week"),
        F.lit("unknown/unassigned").cast(StringType()).alias("day_of_week_name"),
        F.lit(False).cast(BooleanType()).alias("is_weekend"),
        F.lit(False).cast(BooleanType()).alias("is_salary_week"),
        F.lit(False).cast(BooleanType()).alias("is_month_end_slump"),
        F.lit("unknown/unassigned").cast(StringType()).alias("financial_year"),
        F.lit("unknown/unassigned").cast(StringType()).alias("financial_quarter"),
        F.lit("unknown/unassigned").cast(StringType()).alias("indian_season"),
        F.lit(False)
        .cast(BooleanType())
        .alias("is_monsoon_logistics_risk_period"),
        F.lit(False).cast(BooleanType()).alias("is_national_holiday"),
        F.lit(False).cast(BooleanType()).alias("is_major_festival_period"),
        F.lit(False).cast(BooleanType()).alias("is_flagship_sale_event"),
        F.lit("unknown/unassigned").cast(StringType()).alias("festive_season_name"),
        F.lit(-1).cast(IntegerType()).alias("days_to_next_major_festival"),
    )

    return date_spine.unionByName(dummy_date_df)

# ===> TIME DIMENSION <===

@dp.materialized_view(
    name=f"{target_schema}.gold_dim_time",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
    },
    cluster_by = ["time_key"]
)
def gold_dim_time():
    """Generates a complete 24-hour minute-grain time dimension with shopping time bands."""
    time_spine = (
        spark.range(0, 1440)
        .select(
            F.col("id").alias("minute_offset"),
            (F.col("id") / 60).cast(IntegerType()).alias("hour_24"),
            (F.col("id") % 60).cast(IntegerType()).alias("minute"),
        )
        .withColumn(
            "time_key", (F.col("hour_24") * 10000) + (F.col("minute") * 100)
        )
        .withColumn(
            "full_time",
            F.concat(
                F.lpad(F.col("hour_24"), 2, "0"),
                F.lit(":"),
                F.lpad(F.col("minute"), 2, "0"),
                F.lit(":00"),
            ),
        )
        .withColumn(
            "hour_12",
            F.when(F.col("hour_24") == 0, F.lit(12))
            .when(F.col("hour_24") > 12, F.col("hour_24") - 12)
            .otherwise(F.col("hour_24")),
        )
        .withColumn(
            "am_pm", F.when(F.col("hour_24") < 12, F.lit("AM")).otherwise(F.lit("PM"))
        )
        .withColumn(
            "time_of_day_bucket",
            F.when(F.col("hour_24").between(0, 4), F.lit("Late Night"))
            .when(F.col("hour_24").between(5, 7), F.lit("Early Morning"))
            .when(F.col("hour_24").between(8, 11), F.lit("Morning"))
            .when(F.col("hour_24").between(12,16), F.lit("Afternoon"))
            .when(F.col("hour_24").between(17,20), F.lit("Evening"))
            .otherwise(F.lit("Night")),
        )
        .withColumn(
            "is_business_hours", 
            F.col("hour_24").between(9,18),
        )
        .withColumn(
            "work_shift",
            F.when(F.col("hour_24").between(8, 16), F.lit("General Shift"))
            .when(F.col("hour_24").between(16, 24), F.lit("Evening Shift"))
            .otherwise(F.lit("Night Shift")),
        )
        .withColumn("is_peak_shopping_hour", F.col("hour_24").between(18, 22))
        .withColumn(
            "is_flash_sale_window",
            F.col("hour_24").isin(0, 12, 20) & (F.col("minute") < 15),
        )
        .drop("minute_offset")
    )

    dummy_time_df = spark.range(1).select(
        F.lit(-1).cast(IntegerType()).alias("time_key"),
        F.lit("Unknown").cast(StringType()).alias("full_time"),
        F.lit(-1).cast(IntegerType()).alias("hour_24"),
        F.lit(-1).cast(IntegerType()).alias("hour_12"),
        F.lit("Unknown").cast(StringType()).alias("am_pm"),
        F.lit(-1).cast(IntegerType()).alias("minute"),
        F.lit("Unknown").cast(StringType()).alias("time_of_day_bucket"),
        F.lit("Unknown").cast(StringType()).alias("work_shift"),
        F.lit(False).cast(BooleanType()).alias("is_peak_shopping_hour"),
        F.lit(False).cast(BooleanType()).alias("is_business_hours"),
        F.lit(False).cast(BooleanType()).alias("is_flash_sale_window"),
    )

    return time_spine.unionByName(dummy_time_df)



# =============================================================================
# 3. TRANSACTIONAL FACT TABLES
# =============================================================================

# ===> GOLD FACT ORDER ITEMS <=== 

dp.create_streaming_table(
    name=f"{target_schema}.gold_fact_order_items",
    comment="Item-level line items fact table with SCD Type 2 surrogate keys and defensive fallbacks",
    table_properties={
        "delta.checkpointPolicy": "v2",
        "delta.columnMapping.mode": "name",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
        "delta.enableRowTracking": "true",
        "delta.enableDeletionVectors": "true",
    },
    cluster_by=["product_key", "customer_key"],
)
@dp.temporary_view(name= "stg_gold_fact_order_items_cdc")
def stg_gold_fact_order_items_cdc():
    # 1. Pipeline Reads (Forces DAG Lineage & Execution Order)
    silver_obt = (
                    spark.readStream
                    .option("readChangeFeed", "true")
                    .table(f"{source_schema}.silver_obt_order_items")
                    .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
                    .withColumn("order_timestamp", F.to_timestamp(F.concat_ws(" ", F.col("order_date"), F.col("order_time"))))
                )

    dim_products = spark.read.table(f"{target_schema}.gold_dim_products")
    dim_customers = spark.read.table(f"{target_schema}.gold_dim_customers")

    # 2. Defensive Date & Time Key Derivations
    # Date Safety: Null check + Floor ('2020-01-01') and Ceiling ('2030-12-31')
    # Time Safety: Strip non-digits, validate length, pad to HHmmss
    clean_time_str = F.regexp_replace(F.col("f.order_time").cast("string"), r"[^0-9]", "")

    order_time_key_expr = (
        F.when(
            F.col("f.order_time").isNull() | (F.length(clean_time_str) < 4),
            F.lit(-1),
        )
        .otherwise(
            F.rpad(clean_time_str, 6, "0").substr(1, 6).cast(IntegerType())
        )
        .alias("order_time_key")
    )

    # 3. Point-in-Time SCD Type 2 Interval Joins with Surrogate Key Coalescing
    fact_joined = (
        silver_obt.alias("f")
        # Product SCD2 Point-in-Time Lookup
        .join(
            F.broadcast(dim_products).alias("p"),
            (F.col("f.product_id") == F.col("p.product_id"))
            & (F.col("f.order_timestamp") >= F.col("p.valid_from"))
            & (
                (F.col("f.order_timestamp") < F.col("p.valid_to"))
                | F.col("p.valid_to").isNull()
            ),
            "left",
        )
        # Customer SCD2 Point-in-Time Lookup
        .join(
            F.broadcast(dim_customers).alias("c"),
            (F.col("f.customer_id") == F.col("c.customer_id"))
            & (F.col("f.order_timestamp") >= F.col("c.valid_from"))
            & (
                (F.col("f.order_timestamp") < F.col("c.valid_to"))
                | F.col("c.valid_to").isNull()
            ),
            "left",
        )
    )

    # 4. Measure Calculations & Final Schema Projection
    gross_total_expr = F.col("f.item_quantity") * F.col("f.item_unit_price")
    discount_amount_expr = (gross_total_expr * F.col("f.item_discount_pct")) / F.lit(100.0)

    return fact_joined.select(
        # Order & Line Item Identifiers
        F.col("f.order_item_id").alias("order_item_key"),
        F.col("f.order_id").alias("order_key"),
        # Bounded Calendar Keys
        safe_date_key("f.order_date").alias("order_date_key"),
        order_time_key_expr,
        # SCD2 Hash Surrogate Keys (Fallback to -1 Sentinel)
        F.coalesce(F.col("p.product_key"), F.lit(-1).cast(LongType())).alias(
            "product_key"
        ),
        F.coalesce(F.col("c.customer_key"), F.lit(-1).cast(LongType())).alias(
            "customer_key"
        ),
        # Inventory & Price Attributes
        F.col("f.product_stock_quantity"),
        F.col("f.item_quantity"),
        F.col("f.item_unit_cost").alias("item_unit_cost_price"),
        F.col("f.item_unit_price").alias("item_unit_sell_price"),
        # Financial Measures
        gross_total_expr.alias("item_gross_total"),
        (F.col("f.item_quantity") * F.col("f.item_unit_cost")).alias("item_cogs"),
        F.col("f.item_discount_pct"),
        discount_amount_expr.alias("item_discount_amount"),
        (gross_total_expr - discount_amount_expr).alias("item_final_amount"),
        F.col("f._commit_timestamp").alias("change_timestamp"),
        F.col("f._change_type").alias("operation")
    )

dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_fact_order_items",
    source= "stg_gold_fact_order_items_cdc",
    keys=["order_item_key"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "DELETE",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# ===> GOLD FACT ORDERS <===

dp.create_streaming_table(
    name=f"{target_schema}.gold_fact_orders",
    comment=(
        "Order-level grain fact table with SCD Type 2 surrogate keys and"
        " defensive date/time fallbacks"
    ),
    table_properties={
        "delta.checkpointPolicy": "v2",
        "delta.columnMapping.mode": "name",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
        "delta.enableRowTracking": "true",
        "delta.enableDeletionVectors": "true",
    },
    cluster_by=["order_key", "order_date_key", "customer_key"],
)


@dp.temporary_view(name="stg_gold_fact_orders_cdc")
def stg_gold_fact_orders_cdc():
  # 1. Static Lookups
  dim_customers = spark.read.table(f"{target_schema}.gold_dim_customers")
  dim_campaigns = spark.read.table(f"{target_schema}.gold_dim_marketing_campaigns")
  silver_campaigns = spark.read.table(f"{source_schema}.silver_campaigns").select(F.col("campaign_id"), F.col("campaign_discount_pct"))

  # 2. Watermarked Streaming Source with Combined Timestamp
  silver_obt_watermarked = (
      spark.readStream.option("readChangeFeed", "true")
      .table(f"{source_schema}.silver_obt_order_items")
      .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
      .withColumn(
          "order_timestamp",
          F.to_timestamp(
              F.concat_ws(" ", F.col("order_date"), F.col("order_time"))
          ),
      )
      .withWatermark("order_timestamp", "1 hour")
  )

  # 3. Single-Pass Streaming Aggregation (Order Rollups + Attributes)
  order_aggregated = silver_obt_watermarked.groupBy(
      "order_id", "order_timestamp"
  ).agg(
      # Item-Level Economic Summaries
      F.sum(F.col("item_quantity") * F.col("item_unit_price")).alias(
          "sum_gross_total"
      ),
      F.sum(F.col("item_quantity") * F.col("item_unit_cost")).alias("sum_cogs"),
      F.sum(
          (F.col("item_quantity") * F.col("item_unit_price"))
          * F.col("item_discount_pct")
          / F.lit(100.0)
      ).alias("item_discounts_sum"),
      # First-Value Attributes (Identical across all line-items for an order)
      F.first("customer_id").alias("customer_id"),
      F.first("campaign_id").alias("campaign_id"),
      F.first("order_date").alias("order_date"),
      F.first("order_time").alias("order_time"),
      F.first("order_status").alias("order_status"),
      F.first("order_coupon_code").alias("order_coupon_code"),
      F.first("order_discount_pct").alias("order_discount_pct"),
      F.first("order_shipping_fee").alias("order_shipping_fee"),
      F.first("order_tax_amount").alias("order_tax_amount"),
      F.first("customer_last_order_date").alias("customer_last_order_date"),
      F.max("_commit_timestamp").alias("change_timestamp"),
      F.first("_change_type").alias("operation"),
  )

  # 4. Dimension Joins (Point-In-Time SCD2 Lookups)
  joined_orders = (
      order_aggregated.alias("o")
      .join(
          F.broadcast(dim_customers).alias("c"),
          (F.col("o.customer_id") == F.col("c.customer_id"))
          & (F.col("o.order_timestamp") >= F.col("c.valid_from"))
          & (
              (F.col("o.order_timestamp") < F.col("c.valid_to"))
              | F.col("c.valid_to").isNull()
          ),
          "left",
      )
      .join(
          F.broadcast(dim_campaigns).alias("ca"),
          (F.col("o.campaign_id") == F.col("ca.campaign_id"))
          & (F.col("o.order_timestamp") >= F.col("ca.valid_from"))
          & (
              (F.col("o.order_timestamp") < F.col("ca.valid_to"))
              | F.col("ca.valid_to").isNull()
          ),
          "left",
      )
      .join(
          F.broadcast(silver_campaigns).alias("sc"),
          F.col("o.campaign_id") == F.col("sc.campaign_id"),
          "left",  # Left join prevents dropping orders if campaign is missing
      )
  )

  # 5. Clean Time Key Derivation
  clean_time_str = F.regexp_replace(
      F.col("o.order_time").cast("string"), r"[^0-9]", ""
  )
  safe_order_time_key = F.when(
      F.col("o.order_time").isNull() | (F.length(clean_time_str) < 4), F.lit(-1)
  ).otherwise(F.rpad(clean_time_str, 6, "0").substr(1, 6).cast(IntegerType()))

  # 6. Reusable Calculated Measures
  order_subtotal_expr = F.col("o.sum_gross_total") - F.col(
      "o.item_discounts_sum"
  )
  order_discount_amount_expr = (
      order_subtotal_expr * F.col("o.order_discount_pct") / F.lit(100.0)
  )
  campaign_discount_pct_expr = F.coalesce(
      F.col("sc.campaign_discount_pct"), F.lit(0.0)
  )
  campaign_discount_amount_expr = (
      (order_subtotal_expr - order_discount_amount_expr)
      * campaign_discount_pct_expr
      / F.lit(100.0)
  )
  item_discounts_sum_expr = F.coalesce(
      F.col("o.item_discounts_sum"), F.lit(0.0)
  )

  # 7. Final Schema Projection
  return joined_orders.select(
      # Keys
      F.col("o.order_id").alias("order_key"),
      safe_date_key("o.order_date").alias("order_date_key"),
      safe_order_time_key.alias("order_time_key"),
      F.coalesce(F.col("c.customer_key"), F.lit(-1).cast(LongType())).alias(
          "customer_key"
      ),
      safe_date_key("o.customer_last_order_date").alias("last_order_date"),
      F.coalesce(F.col("ca.campaign_key"), F.lit(-1).cast(LongType())).alias(
          "campaign_key"
      ),
      # Attributes & Financial Measures
      F.col("o.order_status").alias("order_status"),
      F.col("o.order_coupon_code").alias("coupon_code"),
      order_subtotal_expr.alias("order_subtotal"),
      F.col("o.order_shipping_fee").alias("order_shipping_fee"),
      F.col("o.order_tax_amount").alias("order_tax_amount"),
      campaign_discount_pct_expr.alias("campaign_discount_pct"),
      F.col("o.order_discount_pct").alias("order_discount_pct"),
      item_discounts_sum_expr.alias("item_discounts_sum"),
      order_discount_amount_expr.alias("order_discount_amount"),
      campaign_discount_amount_expr.alias("campaign_discount_amount"),
      F.when(
          F.col("o.sum_gross_total") > 0,
          (
              item_discounts_sum_expr
              + order_discount_amount_expr
              + campaign_discount_amount_expr
          )
          / F.col("o.sum_gross_total"),
      )
      .otherwise(F.lit(0.0))
      .alias("effective_discount_rate"),
      (
          F.col("o.sum_cogs")
          > (
              order_subtotal_expr
              - order_discount_amount_expr
              - campaign_discount_amount_expr
          )
      ).alias("is_negative_margin_sale"),
      F.col("o.change_timestamp"),
      F.col("o.operation"),
  )


dp.create_auto_cdc_flow(
    target=f"{target_schema}.gold_fact_orders",
    source="stg_gold_fact_orders_cdc",
    keys=["order_key"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "DELETE",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# ===> GOLD FACT SHIPMENTS <===

dp.create_streaming_table(
    name=f"{target_schema}.gold_fact_shipments",
    comment="",
    table_properties={
        "delta.checkpointPolicy": "v2",
        "delta.columnMapping.mode": "name",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
        "delta.enableRowTracking": "true",
        "delta.enableDeletionVectors": "true",
    },
    cluster_by=["shipment_key", "order_key", "shipment_dispatch_date_key"],
)

@dp.temporary_view(name="stg_gold_fact_shipments_cdc")
def stg_gold_fact_shipments_cdc():
    silver_shipments = (
                            spark.readStream
                            .option("readChangeFeed", "true")
                            .table(f"{source_schema}.silver_shipments")
                            .filter(F.col("_change_type").isin(["update_postimage", "insert"]))
                        )

    return (
        silver_shipments.select(
            F.col("shipment_id").alias("shipment_key"),
            F.col("order_id").alias("order_key"),
            F.col("shipment_delivery_city"),
            F.col("shipment_warehouse_city"),
            F.col("shipment_warehouse_state"),
            F.col("shipment_delivery_state"),
            F.col("shipment_method"),
            safe_date_key("shipment_dispatch_date").alias("shipment_dispatch_date_key"),
            safe_date_key("shipment_expected_delivery_date").alias("shipment_expected_delivery_date_key"),
            safe_date_key("shipment_actual_delivery_date").alias("shipment_actual_delivery_date_key"),
            F.when(
                F.col("shipment_actual_delivery_date").isNotNull()
                & F.col("shipment_expected_delivery_date").isNotNull(),
                F.datediff(
                    F.col("shipment_actual_delivery_date"),
                    F.col("shipment_expected_delivery_date"),
                ),
            )
            .otherwise(F.lit(None).cast(IntegerType()))
            .alias("delivery_delay_days"),
            F.when(
                F.col("shipment_warehouse_state").isNotNull()
                & F.col("shipment_delivery_state").isNotNull(),
                F.col("shipment_warehouse_state")
                != F.col("shipment_delivery_state"),
            )
            .otherwise(F.lit(False))
            .alias("is_cross_state_shipment"),
            F.col("_commit_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation")
        )
    )
dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_fact_shipments",
    source= "stg_gold_fact_shipments_cdc",
    keys=["shipment_key"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "DELETE",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"]

)

# ===> GOLD FACT PAYMENTS <===

dp.create_streaming_table(
    name=f"{target_schema}.gold_fact_payments",
    comment="",
    table_properties={
        "delta.checkpointPolicy": "v2",
        "delta.columnMapping.mode": "name",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
        "delta.enableRowTracking": "true",
        "delta.enableDeletionVectors": "true",
    },
    cluster_by=["payment_key", "order_key", "payment_amount"],
)

@dp.temporary_view(name="stg_gold_fact_payments_cdc")
def stg_gold_fact_payments_cdc():
    silver_payments = (
                            spark.readStream
                            .option("readChangeFeed", "true")
                            .table(f"{source_schema}.silver_payments")
                            .filter(F.col("_change_type").isin(["update_postimage", "insert"]))
                      )

    return (
        silver_payments.select(
            # Payment Attributes
            F.col("payment_id").alias("payment_key"),
            F.col("order_id").alias("order_key"),
            safe_date_key("payment_date").alias("payment_date_key"),
            F.col("payment_method"),
            F.col("payment_status"),
            F.col("payment_amount"),
            F.col("payment_transaction_fee"),
            F.col("payment_refund_amount"),
            F.col("_commit_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation")
        )
    )
dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_fact_payments",
    source= "stg_gold_fact_payments_cdc",
    keys=["payment_key"],
    sequence_by=F.col("change_timestamp"),
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# ===> GOLD FACT MARKETING CAMPAIGNS <===

dp.create_streaming_table(
    name=f"{target_schema}.gold_fact_marketing_campaigns",
    comment="Campaign performance fact table aligned with SCD Type 2 campaign surrogate keys",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true"
    },
    cluster_by=["campaign_key"],
)
@dp.temporary_view(name="stg_gold_fact_marketing_campaigns_cdc")
def stg_gold_fact_marketing_campaigns_cdc():
    silver_campaigns = (
                            spark.readStream
                            .option("readChangeFeed", "true")
                            .table(f"{source_schema}.silver_campaigns")
                            .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
                            .select(
                                F.col("campaign_id"),
                                F.col("campaign_discount_pct"),
                                F.col("campaign_conversions"),
                                F.col("campaign_revenue"),
                                F.col("campaign_impressions"),
                                F.col("campaign_clicks"),
                                F.col("campaign_cost"),
                                F.col("campaign_roi"),
                                F.col("_commit_timestamp").alias("change_timestamp"),
                                F.col("_change_type").alias("operation")
                            )
                        )

    dim_campaigns = spark.read.table(f"{target_schema}.gold_dim_marketing_campaigns")

    # Resolve SCD2 campaign surrogate key and aggregate directly to 1 row per campaign_key
    return (
        silver_campaigns.alias("s")
        .join(
            dim_campaigns.alias("ca"),
            (F.col("s.campaign_id") == F.col("ca.campaign_id"))
            & (F.col("ca.valid_to").isNull()),
            "left",
        ).select(
            F.col("ca.campaign_key"),
            F.col("campaign_discount_pct"),
            F.col("campaign_conversions"),
            F.col("campaign_revenue"),
            F.col("campaign_impressions"),
            F.col("campaign_clicks"),
            F.col("campaign_cost"),
            F.col("campaign_roi"),
            F.col("change_timestamp"),
            F.col("operation")
        )
    )

dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_fact_marketing_campaigns",
    source= "stg_gold_fact_marketing_campaigns_cdc",
    keys=["campaign_key"],
    sequence_by=F.col("change_timestamp"),
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# =============================================================================
# 4. UNNESTED FACT TABLES (REVIEWS & RETURNS)
# =============================================================================

# ===> GOLD FACT REVIEWS <===

dp.create_streaming_table(
    name=f"{target_schema}.gold_fact_reviews",
    comment="Customer reviews fact table unnested from Silver OBT with SCD Type 2 surrogate keys and defensive date bounds",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
    },
    cluster_by=["product_key", "customer_key", "order_date_key"],
)
@dp.temporary_view(name="stg_gold_fact_reviews_cdc")
def stg_gold_fact_reviews_cdc():
    # 1. Pipeline Reads (Registers DAG Lineage & Dependencies)
    silver_reviews = (
                        spark.readStream
                        .option("readChangeFeed", "true")
                        .table(f"{source_schema}.silver_reviews")
                        .filter(F.col("_change_type").isin(["update_postimage", "insert"]))
                        .withColumnRenamed("order_id", "order_key")
                    )

    order_date_key_map = spark.read.table(f"{target_schema}.gold_fact_orders").select("order_key","order_date_key")
    dim_date = spark.read.table(f"{target_schema}.gold_dim_date").select("date_key", "calendar_date")
    order_date_map = (
                        order_date_key_map.alias("odkm")
                        .join(F.broadcast(dim_date).alias("d"), F.col("odkm.order_date_key") == F.col("d.date_key"), "inner")
                        .select(
                            F.col("odkm.order_key"),
                            F.col("odkm.order_date_key"),
                            F.col("d.calendar_date").alias("order_date")
                        )
                    )

    dim_products = spark.read.table(f"{target_schema}.gold_dim_products")
    dim_customers = spark.read.table(f"{target_schema}.gold_dim_customers")

    mapped_reviews = (
                        silver_reviews.alias("sr")
                        .join(order_date_map.alias("odm"), "order_key", "inner")
                    )

    # 4. Point-in-Time SCD Type 2 Interval Joins
    # Uses review_date (falling back to order_date) as the temporal lookup anchor
    review_anchor_date = F.coalesce(
        F.col("r.review_date"),
        F.col("r.order_date"),
    )

    joined_reviews = (
        mapped_reviews.alias("r")
        # Product SCD2 Point-in-Time Lookup
        .join(
            dim_products.alias("p"),
            (F.col("r.product_id") == F.col("p.product_id"))
            & (review_anchor_date >= F.col("p.valid_from"))
            & (
                (review_anchor_date < F.col("p.valid_to"))
                | F.col("p.valid_to").isNull()
            ),
            "left",
        )
        # Customer SCD2 Point-in-Time Lookup
        .join(
            dim_customers.alias("c"),
            (F.col("r.customer_id") == F.col("c.customer_id"))
            & (review_anchor_date >= F.col("c.valid_from"))
            & (
                (review_anchor_date < F.col("c.valid_to"))
                | F.col("c.valid_to").isNull()
            ),
            "left",
        )
    )

    # 5. Final Schema Projection Matching Table Layout
    return joined_reviews.select(
        # Primary Key (Grain)
        F.col("r.review_id").alias("review_key"),
        # Foreign Keys & Degenerate Dimensions
        F.col("r.order_key"),
        F.col("r.order_date_key"),
        # Resolved SCD2 Hash Surrogate Keys (Fallback to -1)
        F.coalesce(F.col("c.customer_key"), F.lit(-1).cast(LongType())).alias("customer_key"),
        F.coalesce(F.col("p.product_key"), F.lit(-1).cast(LongType())).alias("product_key"),
        safe_date_key("r.review_date").alias("review_date_key"),
        # Review Attributes & Measures
        F.col("r.rating"),
        F.col("r.review_sentiment"),
        F.col("r.verified_purchase"),
        F.col("_commit_timestamp").alias("change_timestamp"),
        F.col("_change_type").alias("operation")
    )

dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_fact_reviews",
    source= "stg_gold_fact_reviews_cdc",
    keys=["review_key"],
    sequence_by=F.col("change_timestamp"),
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)


# ===> GOLD FACT RETURNS <===

dp.create_streaming_table(
    name=f"{target_schema}.gold_fact_returns",
    comment="",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true"
    },
    cluster_by=["product_key", "customer_key", "order_date_key"],
)

@dp.temporary_view(name="stg_gold_fact_returns_cdc")
def stg_gold_fact_returns_cdc():
    # 1. Pipeline Reads (Registers DAG Lineage & Dependencies)
    silver_returns = (
                        spark.readStream
                        .option("readChangeFeed", "true")
                        .table(f"{source_schema}.silver_returns")
                        .filter(F.col("_change_type").isin(["update_postimage", "insert"]))
                        .withColumnRenamed("order_id", "order_key")
                    )

    order_date_key_map = spark.read.table(f"{target_schema}.gold_fact_orders").select("order_key","order_date_key")
    dim_date = spark.read.table(f"{target_schema}.gold_dim_date").select("date_key", "calendar_date")
    order_date_map = (
                        order_date_key_map.alias("odkm")
                        .join(F.broadcast(dim_date).alias("d"), F.col("odkm.order_date_key") == F.col("d.date_key"), "inner")
                        .select(
                            F.col("odkm.order_key"),
                            F.col("odkm.order_date_key"),
                            F.col("d.calendar_date").alias("order_date")
                        )
                    )

    dim_products = spark.read.table(f"{target_schema}.gold_dim_products")
    dim_customers = spark.read.table(f"{target_schema}.gold_dim_customers")

    mapped_returns = (
                        silver_returns.alias("sr")
                        .join(order_date_map.alias("odm"), "order_key", "inner")
                    )

    # 4. Point-in-Time SCD Type 2 Interval Joins
    # Uses review_date (falling back to order_date) as the temporal lookup anchor
    return_anchor_date = F.coalesce(
        F.col("r.return_date"),
        F.col("r.order_date")
    )

    joined_returns = (
        mapped_returns.alias("r")
        # Product SCD2 Point-in-Time Lookup
        .join(
            dim_products.alias("p"),
            (F.col("r.product_id") == F.col("p.product_id"))
            & (return_anchor_date >= F.col("p.valid_from"))
            & (
                (return_anchor_date < F.col("p.valid_to"))
                | F.col("p.valid_to").isNull()
            ),
            "left",
        )
        # Customer SCD2 Point-in-Time Lookup
        .join(
            dim_customers.alias("c"),
            (F.col("r.customer_id") == F.col("c.customer_id"))
            & (return_anchor_date >= F.col("c.valid_from"))
            & (
                (return_anchor_date < F.col("c.valid_to"))
                | F.col("c.valid_to").isNull()
            ),
            "left",
        )
    )

    # 5. Final Schema Projection Matching Table Layout
    return joined_returns.select(
        # Primary Key (Grain)
        F.col("r.return_id").alias("return_key"),
        # Foreign Keys & Degenerate Dimensions
        F.col("r.order_key"),
        F.col("r.order_date_key"),
        # Resolved SCD2 Hash Surrogate Keys (Fallback to -1)
        F.coalesce(F.col("c.customer_key"), F.lit(-1).cast(LongType())).alias("customer_key"),
        F.coalesce(F.col("p.product_key"), F.lit(-1).cast(LongType())).alias("product_key"),
        safe_date_key("r.return_date").alias("return_date_key"),
        # Review Attributes & Measures
        F.col("r.return_reason"),
        F.col("r.refund_amount"),
        F.col("r.return_status"),
        F.col("_commit_timestamp").alias("change_timestamp"),
        F.col("_change_type").alias("operation")
    )

dp.create_auto_cdc_flow(
    target= f"{target_schema}.gold_fact_returns",
    source= "stg_gold_fact_returns_cdc",
    keys=["return_key"],
    sequence_by=F.col("change_timestamp"),
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# =============================================================================
# 5. DAILY ACCUMULATING SNAPSHOT FACT TABLES
# =============================================================================


@dp.materialized_view(
    name=f"{target_schema}.gold_fact_customer_daily",
    comment="Daily customer snapshot at (date_key, customer_id) grain with resolved SCD2 customer_key",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
    },
    cluster_by=["customer_key", "date_key"],
)
def gold_fact_customer_daily():
    """Daily accumulating snapshot of customer behavioral metrics, return & review propensities."""
    # 1. Pipeline Reads
    customers = dp.read(f"{target_schema}.gold_dim_customers")
    products = dp.read(f"{target_schema}.gold_dim_products")
    dates = dp.read(f"{target_schema}.gold_dim_date")
    orders = dp.read(f"{target_schema}.gold_fact_orders")
    returns = dp.read(f"{target_schema}.gold_fact_returns")
    reviews = dp.read(f"{target_schema}.gold_fact_reviews")

    # 2. Natural Key Lookup Maps & Broadcast Setup
    cust_id_map = (
        customers.filter(
            (F.col("customer_key") != -1) & F.col("customer_id").isNotNull()
        )
        .select("customer_key", "customer_id")
    )
    cust_map_broadcast = F.broadcast(cust_id_map)

    prod_id_map = (
        products.filter(
            (F.col("product_key") != -1) & F.col("product_id").isNotNull()
        )
        .select("product_key", "product_id")
    )
    prod_map_broadcast = F.broadcast(prod_id_map)

    dates_broadcast = F.broadcast(
        dates.select(
            F.col("date_key").alias("d_key"),
            F.col("calendar_date").alias("cal_date"),
        )
    )

    # 3. Base Spine at customer_id Grain (Bounded by Earliest Signup Date)
    customer_base = (
        customers.filter(
            (F.col("customer_key") != -1) & F.col("customer_id").isNotNull()
        )
        .groupBy("customer_id")
        .agg(
            # Defensive fallback to data floor if signup_date is null
            F.coalesce(
                F.min(F.to_date("signup_date")), F.to_date(F.lit("2023-01-01"))
            ).alias("signup_date")
        )
    )

    customer_spine = (
        customer_base.join(
            F.broadcast(
                dates.select(F.col("calendar_date"), F.col("date_key"))
            ),
            dates["calendar_date"] >= customer_base["signup_date"],
            "inner",
        )
        .select("customer_id", "date_key", "calendar_date")
    )

    # 4. Enrich Fact Events with Natural Keys and Calendar Dates
    orders_enriched = (
        orders.filter(F.col("order_status") == "delivered")
        .join(cust_map_broadcast, "customer_key", "inner")
        .join(
            dates_broadcast,
            F.col("order_date_key") == F.col("d_key"),
            "inner",
        )
        .select(
            "order_key",
            "customer_id",
            F.col("cal_date").alias("o_date"),
            "effective_discount_rate",
        )
    )

    reviews_enriched = (
        reviews.join(cust_map_broadcast, "customer_key", "inner")
        .join(prod_map_broadcast, "product_key", "inner")
        .join(
            dates_broadcast,
            F.col("review_date_key") == F.col("d_key"),
            "inner",
        )
        .select(
            "review_key",
            "customer_id",
            "product_id",
            F.col("cal_date").alias("rv_date"),
            "rating",
            "review_sentiment",
        )
    )

    returns_enriched = (
        returns.join(cust_map_broadcast, "customer_key", "inner")
        .join(prod_map_broadcast, "product_key", "inner")
        .join(
            dates_broadcast,
            F.col("return_date_key") == F.col("d_key"),
            "inner",
        )
        .select(
            "return_key",
            "customer_id",
            "product_id",
            F.col("cal_date").alias("rt_date"),
        )
    )

    # 5. Cumulative Rollups Against the Date Spine (customer_id Grain)
    customer_daily_orders = (
        customer_spine.alias("cs")
        .join(
            orders_enriched.alias("oe"),
            (F.col("cs.customer_id") == F.col("oe.customer_id"))
            & (F.col("oe.o_date") <= F.col("cs.calendar_date")),
            "left",
        )
        .groupBy("cs.customer_id", "cs.date_key", "cs.calendar_date")
        .agg(
            F.count("oe.order_key").alias("total_completed_orders"),
            F.count(
                F.when(F.col("oe.effective_discount_rate") > 0.3, 1)
            ).alias("high_discount_orders"),
        )
    )

    customer_daily_reviews = (
        customer_spine.alias("cs")
        .join(
            reviews_enriched.alias("rve"),
            (F.col("cs.customer_id") == F.col("rve.customer_id"))
            & (F.col("rve.rv_date") <= F.col("cs.calendar_date")),
            "left",
        )
        .groupBy("cs.customer_id", "cs.date_key")
        .agg(
            F.count("rve.review_key").alias("total_reviews"),
            F.avg("rve.rating").alias("avg_given_rating"),
        )
    )

    customer_daily_returns = (
        customer_spine.alias("cs")
        .join(
            returns_enriched.alias("rte"),
            (F.col("cs.customer_id") == F.col("rte.customer_id"))
            & (F.col("rte.rt_date") <= F.col("cs.calendar_date")),
            "left",
        )
        .groupBy("cs.customer_id", "cs.date_key")
        .agg(F.count("rte.return_key").alias("total_returns"))
    )

    # 6. Post-Return Negative Reviews (Resolved by product_id & Deduplicated)
    returns_with_reviews = (
        returns_enriched.alias("ret")
        .join(
            reviews_enriched.alias("rev"),
            (F.col("ret.customer_id") == F.col("rev.customer_id"))
            & (F.col("ret.product_id") == F.col("rev.product_id"))
            & (
                F.datediff(F.col("rev.rv_date"), F.col("ret.rt_date")).between(
                    0, 7
                )
            ),
            "inner",
        )
        .select(
            F.col("ret.customer_id"),
            F.col("rev.review_key"),
            F.col("rev.rv_date"),
            F.col("rev.rating"),
            F.col("rev.review_sentiment"),
        )
        .dropDuplicates(["customer_id", "review_key"])
    )

    post_return_negative_activity = (
        customer_spine.alias("cs")
        .join(
            returns_with_reviews.alias("rwr"),
            (F.col("cs.customer_id") == F.col("rwr.customer_id"))
            # Prevents temporal data leakage: review must have occurred on or before snapshot date
            & (F.col("rwr.rv_date") <= F.col("cs.calendar_date")),
            "left",
        )
        .groupBy("cs.customer_id", "cs.date_key")
        .agg(
            F.when(
                F.count("rwr.review_key") > 0,
                (
                    F.count(
                        F.when(
                            (F.col("rwr.rating") <= 2)
                            | (F.col("rwr.review_sentiment") == "negative"),
                            1,
                        )
                    )
                    / F.count("rwr.review_key")
                )
                * 100.0,
            )
            .otherwise(F.lit(0.0))
            .alias("negative_review_rate_post_return")
        )
    )

    # 7. Consolidate Metrics and Resolve Point-in-Time customer_key
    consolidated_snapshot = (
        customer_daily_orders.alias("cdo")
        .join(
            customer_daily_reviews.alias("cdr"),
            (F.col("cdo.customer_id") == F.col("cdr.customer_id"))
            & (F.col("cdo.date_key") == F.col("cdr.date_key")),
            "inner",
        )
        .join(
            customer_daily_returns.alias("cdrt"),
            (F.col("cdo.customer_id") == F.col("cdrt.customer_id"))
            & (F.col("cdo.date_key") == F.col("cdrt.date_key")),
            "inner",
        )
        .join(
            post_return_negative_activity.alias("prn"),
            (F.col("cdo.customer_id") == F.col("prn.customer_id"))
            & (F.col("cdo.date_key") == F.col("prn.date_key")),
            "inner",
        )
        # Point-in-time lookup to resolve active customer_key on that calendar date
        .join(
            customers.alias("c"),
            (F.col("cdo.customer_id") == F.col("c.customer_id"))
            & (F.col("cdo.calendar_date") >= F.to_date(F.col("c.valid_from")))
            & (
                (F.col("cdo.calendar_date") < F.to_date(F.col("c.valid_to")))
                | F.col("c.valid_to").isNull()
            ),
            "left",
        )
    )

    # 8. Final Schema Projection
    return consolidated_snapshot.select(
        # Grain Keys (Primary Logical Grain: date_key + customer_id)
        F.col("cdo.date_key"),
        F.col("cdo.customer_id"),
        # Resolved SCD Type 2 Surrogate Foreign Key (with Sentinel Fallback)
        F.coalesce(F.col("c.customer_key"), F.lit(-1).cast(LongType())).alias(
            "customer_key"
        ),
        # Behavioral Propensity Metrics
        F.when(
            F.col("cdo.total_completed_orders") > 0,
            F.col("cdr.total_reviews") / F.col("cdo.total_completed_orders"),
        )
        .otherwise(F.lit(0.0))
        .alias("customer_review_propensity"),
        F.when(
            F.col("cdo.total_completed_orders") > 0,
            F.col("cdrt.total_returns") / F.col("cdo.total_completed_orders"),
        )
        .otherwise(F.lit(0.0))
        .alias("customer_return_propensity"),
        F.coalesce(F.col("cdr.avg_given_rating"), F.lit(0.0)).alias(
            "avg_given_rating"
        ),
        F.coalesce(
            F.col("prn.negative_review_rate_post_return"), F.lit(0.0)
        ).alias("negative_review_rate_post_return"),
        F.when(
            F.col("cdo.total_completed_orders") > 0,
            F.col("cdo.high_discount_orders")
            / F.col("cdo.total_completed_orders"),
        )
        .otherwise(F.lit(0.0))
        .alias("customer_discount_dependence_score"),
    )

@dp.materialized_view(
    name=f"{target_schema}.gold_fact_products_daily",
    comment="Daily product snapshot at (date_key, product_id) grain with resolved SCD2 product_key",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
    },
    cluster_by=["product_key", "date_key"],
)

def gold_fact_products_daily():
    """Daily accumulating product metrics with rolling sentiment, ratings, and return rates."""
    products = dp.read(f"{target_schema}.gold_dim_products")
    dates = dp.read(f"{target_schema}.gold_dim_date")
    reviews = dp.read(f"{target_schema}.gold_fact_reviews")
    returns = dp.read(f"{target_schema}.gold_fact_returns")
    order_items = dp.read(f"{target_schema}.gold_fact_order_items")

    # 1. Product Natural Key Mapping & Spine at product_id Grain
    prod_id_map = products.filter(
        (F.col("product_key") != -1) & F.col("product_id").isNotNull()
    ).select("product_key", "product_id")

    product_base = (
        products.filter(
            (F.col("product_key") != -1) & F.col("product_id").isNotNull()
        )
        .groupBy("product_id")
        .agg(F.min(F.to_date("launch_date")).alias("launch_date"))
    )

    product_spine = (
        product_base.join(
            F.broadcast(
                dates.select(F.col("calendar_date"), F.col("date_key"))
            ),
            dates["calendar_date"] >= product_base["launch_date"],
            "inner",
        )
        .select("product_id", "date_key", "calendar_date")
    )

    # 2. Enrich Fact Events with product_id and Calendar Dates
    dates_broadcast = F.broadcast(
        dates.select(
            F.col("date_key").alias("d_key"),
            F.col("calendar_date").alias("cal_date"),
        )
    )
    prod_map_broadcast = F.broadcast(prod_id_map)

    reviews_enriched = (
        reviews.join(prod_map_broadcast, "product_key", "inner")
        .join(
            dates_broadcast,
            F.col("review_date_key") == F.col("d_key"),
            "inner",
        )
        .select(
            "review_key",
            "product_id",
            F.col("cal_date").alias("rv_date"),
            "rating",
            "review_sentiment",
            "verified_purchase",
        )
    )

    order_items_enriched = (
        order_items.join(prod_map_broadcast, "product_key", "inner")
        .join(
            dates_broadcast,
            F.col("order_date_key") == F.col("d_key"),
            "inner",
        )
        .select(
            "order_item_key",
            "product_id",
            F.col("cal_date").alias("oi_date"),
            "item_quantity",
        )
    )

    returns_enriched = (
        returns.join(prod_map_broadcast, "product_key", "inner")
        .join(
            dates_broadcast,
            F.col("return_date_key") == F.col("d_key"),
            "inner",
        )
        .select(
            "return_key",
            "product_id",
            F.col("cal_date").alias("rt_date"),
            "return_reason",
        )
    )

    # 3. Rolling Reviews & Sentiment Analysis (product_id Grain)
    product_review_metrics = (
        product_spine.alias("ps")
        .join(
            reviews_enriched.alias("rve"),
            (F.col("ps.product_id") == F.col("rve.product_id"))
            & (F.col("rve.rv_date") <= F.col("ps.calendar_date")),
            "left",
        )
        .groupBy("ps.product_id", "ps.date_key", "ps.calendar_date")
        .agg(
            F.avg("rve.rating").alias("avg_rating"),
            F.expr("percentile_approx(rve.rating, 0.5)").alias("median_rating"),
            F.var_samp("rve.rating").alias("rating_variance"),
            F.avg(
                F.when(
                    F.datediff(F.col("ps.calendar_date"), F.col("rve.rv_date"))
                    <= 30,
                    F.col("rve.rating"),
                )
            ).alias("avg_rating_rolling_30"),
            F.avg(
                F.when(
                    F.datediff(F.col("ps.calendar_date"), F.col("rve.rv_date"))
                    <= 60,
                    F.col("rve.rating"),
                )
            ).alias("avg_rating_rolling_60"),
            F.avg(
                F.when(
                    F.datediff(F.col("ps.calendar_date"), F.col("rve.rv_date"))
                    <= 90,
                    F.col("rve.rating"),
                )
            ).alias("avg_rating_rolling_90"),
            F.when(
                F.count("rve.review_key") > 0,
                F.count(F.when(F.col("rve.review_sentiment") == "positive", 1))
                / F.count("rve.review_key"),
            )
            .otherwise(F.lit(0.0))
            .alias("review_sentiment_ratio_overall"),
            F.when(
                F.count(
                    F.when(
                        F.datediff(
                            F.col("ps.calendar_date"), F.col("rve.rv_date")
                        )
                        <= 30,
                        1,
                    )
                )
                > 0,
                F.count(
                    F.when(
                        (F.col("rve.review_sentiment") == "positive")
                        & (
                            F.datediff(
                                F.col("ps.calendar_date"), F.col("rve.rv_date")
                            )
                            <= 30
                        ),
                        1,
                    )
                )
                / F.count(
                    F.when(
                        F.datediff(
                            F.col("ps.calendar_date"), F.col("rve.rv_date")
                        )
                        <= 30,
                        1,
                    )
                ),
            )
            .otherwise(F.lit(0.0))
            .alias("review_sentiment_ratio_30_rolling"),
            F.when(
                F.count(
                    F.when(
                        F.datediff(
                            F.col("ps.calendar_date"), F.col("rve.rv_date")
                        )
                        <= 60,
                        1,
                    )
                )
                > 0,
                F.count(
                    F.when(
                        (F.col("rve.review_sentiment") == "positive")
                        & (
                            F.datediff(
                                F.col("ps.calendar_date"), F.col("rve.rv_date")
                            )
                            <= 60
                        ),
                        1,
                    )
                )
                / F.count(
                    F.when(
                        F.datediff(
                            F.col("ps.calendar_date"), F.col("rve.rv_date")
                        )
                        <= 60,
                        1,
                    )
                ),
            )
            .otherwise(F.lit(0.0))
            .alias("review_sentiment_ratio_60_rolling"),
            F.when(
                F.count(
                    F.when(
                        F.datediff(
                            F.col("ps.calendar_date"), F.col("rve.rv_date")
                        )
                        <= 90,
                        1,
                    )
                )
                > 0,
                F.count(
                    F.when(
                        (F.col("rve.review_sentiment") == "positive")
                        & (
                            F.datediff(
                                F.col("ps.calendar_date"), F.col("rve.rv_date")
                            )
                            <= 90
                        ),
                        1,
                    )
                )
                / F.count(
                    F.when(
                        F.datediff(
                            F.col("ps.calendar_date"), F.col("rve.rv_date")
                        )
                        <= 90,
                        1,
                    )
                ),
            )
            .otherwise(F.lit(0.0))
            .alias("review_sentiment_ratio_90_rolling"),
            F.when(
                F.count("rve.review_key") > 0,
                (
                    F.count(F.when(F.col("rve.verified_purchase") == True, 1))
                    / F.count("rve.review_key")
                )
                * 100.0,
            )
            .otherwise(F.lit(0.0))
            .alias("verified_purchase_pct"),
            F.count("rve.review_key").alias("cumulative_reviews"),
        )
    )

    # 4. Units Sold & Sales Velocity (product_id Grain)
    units_sold_metrics = (
        product_spine.alias("ps")
        .join(
            order_items_enriched.alias("oie"),
            (F.col("ps.product_id") == F.col("oie.product_id"))
            & (F.col("oie.oi_date") <= F.col("ps.calendar_date")),
            "left",
        )
        .groupBy("ps.product_id", "ps.date_key", "ps.calendar_date")
        .agg(
            F.coalesce(F.sum("oie.item_quantity"), F.lit(0)).alias(
                "cumulative_units_sold"
            ),
            F.coalesce(
                F.sum(
                    F.when(
                        F.datediff(
                            F.col("ps.calendar_date"), F.col("oie.oi_date")
                        )
                        <= 30,
                        F.col("oie.item_quantity"),
                    )
                ),
                F.lit(0),
            ).alias("units_sold_30_days"),
        )
    )

    # 5. Rolling Returns & Dominant Return Reason (product_id Grain)
    returns_metrics = (
        product_spine.alias("ps")
        .join(
            returns_enriched.alias("rte"),
            (F.col("ps.product_id") == F.col("rte.product_id"))
            & (F.col("rte.rt_date") <= F.col("ps.calendar_date")),
            "left",
        )
        .groupBy("ps.product_id", "ps.date_key", "ps.calendar_date")
        .agg(
            F.count(
                F.when(
                    F.datediff(F.col("ps.calendar_date"), F.col("rte.rt_date"))
                    <= 30,
                    1,
                )
            ).alias("products_returned_30_days"),
            F.expr("approx_top_k(rte.return_reason, 1)[0].item").alias(
                "product_most_frequent_return_reason"
            ),
        )
    )

    # 6. Consolidated Snapshot & SCD2 Point-in-Time Key Resolution
    consolidated_snapshot = (
        product_review_metrics.alias("prm")
        .join(
            units_sold_metrics.alias("usm"),
            (F.col("prm.product_id") == F.col("usm.product_id"))
            & (F.col("prm.date_key") == F.col("usm.date_key")),
            "inner",
        )
        .join(
            returns_metrics.alias("rm"),
            (F.col("prm.product_id") == F.col("rm.product_id"))
            & (F.col("prm.date_key") == F.col("rm.date_key")),
            "inner",
        )
        .join(
            products.alias("p"),
            (F.col("prm.product_id") == F.col("p.product_id"))
            & (F.col("prm.calendar_date") >= F.col("p.valid_from"))
            & (
                (F.col("prm.calendar_date") < F.col("p.valid_to"))
                | F.col("p.valid_to").isNull()
            ),
            "left",
        )
    )

    # 7. Final Schema Projection
    return consolidated_snapshot.select(
        F.col("prm.date_key"),
        F.col("prm.product_id"),
        F.coalesce(F.col("p.product_key"), F.lit(-1).cast(LongType())).alias(
            "product_key"
        ),
        F.coalesce(F.col("prm.avg_rating"), F.lit(0.0)).alias("avg_rating"),
        F.coalesce(F.col("prm.median_rating"), F.lit(0.0)).alias(
            "median_rating"
        ),
        F.coalesce(F.col("prm.avg_rating_rolling_30"), F.lit(0.0)).alias(
            "avg_rating_rolling_30"
        ),
        F.coalesce(F.col("prm.avg_rating_rolling_60"), F.lit(0.0)).alias(
            "avg_rating_rolling_60"
        ),
        F.coalesce(F.col("prm.avg_rating_rolling_90"), F.lit(0.0)).alias(
            "avg_rating_rolling_90"
        ),
        F.coalesce(F.col("prm.rating_variance"), F.lit(0.0)).alias(
            "rating_variance"
        ),
        F.col("prm.review_sentiment_ratio_overall"),
        F.col("prm.review_sentiment_ratio_30_rolling"),
        F.col("prm.review_sentiment_ratio_60_rolling"),
        F.col("prm.review_sentiment_ratio_90_rolling"),
        F.when(
            F.col("usm.cumulative_units_sold") > 0,
            (
                F.col("prm.cumulative_reviews")
                / F.col("usm.cumulative_units_sold")
            )
            * 100.0,
        )
        .otherwise(F.lit(0.0))
        .alias("review_velocity_100"),
        F.col("prm.verified_purchase_pct"),
        F.when(
            F.col("usm.units_sold_30_days") > 0,
            (
                F.col("rm.products_returned_30_days")
                / F.col("usm.units_sold_30_days")
            )
            * 100.0,
        )
        .otherwise(F.lit(0.0))
        .alias("product_rolling_30_return_rate"),
        F.coalesce(
            F.col("rm.product_most_frequent_return_reason"),
            F.lit("None Recorded"),
        ).alias("product_most_frequent_return_reason"),
    )