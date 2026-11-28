from pyspark.sql.types import *
import pyspark.sql.functions as F
from pyspark import pipelines as dp

target_schema = spark.conf.get("pipeline.silver_schema_param")
source_schema = spark.conf.get("pipeline.bronze_schema_param")

# Important re-used functions


def clean_string_cols(df):
        """Trims whitespace and converts string columns to lowercase in a single plan step."""
        return df.select([
            F.lower(F.trim(F.col(c))).alias(c) if t == "string" else F.col(c)
            for c, t in df.dtypes
        ])

def clean_id_col(df, col_name, pattern = r"[^0-9]", target_type=LongType()):

    """
    Trims string IDs, strips out prefix text matching pattern, 
    and casts to integer/numeric.
    """
    cleaned_col = F.regexp_replace(F.trim(F.col(col_name)), pattern, "")
    return df.withColumn(col_name, cleaned_col.cast(target_type))

def derive_struct_schema(source_df, column_list):
    
    """
    Extracts StructField metadata from source_df for specified columns 
    and returns a dynamic StructType preserving exact data types & nullability. """

    field_map = {field.name: field for field in source_df.schema.fields}
    return StructType([field_map[col] for col in column_list if col in field_map])

# Informational checks: Warn and log to event log, but retain the record

# ==> OBT EXPECTATIONS <==

OBT_WARN_EXPECTATIONS = {

    # ID Checks

    "valid_order_item_id": "order_item_id IS NOT NULL",
    "valid_order_id": "order_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_product_id": "product_id IS NOT NULL",

    # Order Items

    "positive_quantity": "item_quantity > 0",
    "positive_unit_price": "item_unit_price > 0",
    "valid_item_discount_pct": "item_discount_pct BETWEEN 0 AND 100",

    # Orders

    "valid_order_discount_pct": "order_discount_pct BETWEEN 0 AND 100",
    "valid_order_status": "order_status IN ('returned', 'processing', 'failed', 'delivered', 'cancelled')",
    "non_negative_final_amount": "order_final_amount >= 0",

    # Customers

    "valid_customer_gender": "customer_gender IN ('male', 'female', 'other')",
    "valid_customer_status": "customer_status IN ('churned', 'active', 'never purchased', 'at risk')",
    "valid_customer_segment": "customer_segment IN ('budget', 'regular', 'premium', 'new')",
    "valid_preferred_device": "customer_preferred_device IN ('mobile app', 'desktop', 'mobile web') OR customer_preferred_device IS NULL",
    "valid_age_grp": """
        (customer_age IS NULL) OR (customer_age_grp_lw IS NULL) OR
        (customer_age_grp_hg IS NULL) OR (customer_age BETWEEN
        customer_age_grp_lw AND customer_age_grp_hg)
    """,
    "valid_customer_age": "(customer_age IS NULL) OR (customer_age > 0)",
    "valid_loyalty_tier": "customer_loyalty_tier IN ('bronze','silver','gold','platinum')",

    # Products 

    "valid_product_type": "product_type IN ('premium','budget','standard','exclusive')",

}

# ==> CAMPAIGNS EXPECTATIONS <==

CAMPAIGNS_WARN_EXPECTATIONS = {
    "valid_campaign_id": "campaign_id IS NOT NULL",
    "valid_campaign_channel": "campaign_channel IS NULL OR campaign_channel IN ('direct/app','social media - instagram', 'organic search', 'sms marketing', 'email marketing', 'referral', 'affiliate', 'social media - facebook', 'paid search', 'influencer marketing')",
    "valid_campaign_type": "campaign_type IS NULL OR campaign_type IN ('new product launch','loyalty program','seasonal sale','festival special','clearance sale', 'retargeting', 'brand awareness', 'flash sale')",
    "campaign_target_segment":"campaign_target_segment IS NULL OR campaign_target_segment IN ('premium', 'regular', 'all', 'budget', 'new')",
    "valid_campaign_discount": "campaign_discount_pct IS NULL OR campaign_discount_pct BETWEEN 0 AND 100",
    "valid_campaign_dates": "campaign_start_date IS NULL OR campaign_start_date <= campaign_end_date",
    "non_negative_conversions": "campaign_conversions IS NULL OR campaign_conversions >= 0",
    "non_negative_revenue": "campaign_revenue IS NULL OR campaign_revenue >= 0",
    "non_negative_impressions": "campaign_impressions IS NULL OR campaign_impressions >= 0",
    "non_negative_clicks": "campaign_clicks IS NULL OR campaign_clicks >= 0",

}
# ==> REVIEWS EXPECTATIONS <==

REVIEWS_WARN_EXPECTATIONS = {
    "valid_review_id": "review_id IS NOT NULL",
    "valid_order_id": "order_id IS NOT NULL",
    "valid_product_id": "product_id IS NOT NULL",
    "valid_review_sentiment": (
        "review_sentiment IS NULL OR review_sentiment IN ('positive',"
        " 'negative', 'neutral')"
    ),
    "valid_rating": "rating BETWEEN 1 AND 5",
}

# ==> RETURNS EXPECTATIONS <==

RETURNS_WARN_EXPECTATIONS = {
    "valid_return_id": "return_id IS NOT NULL",
    "valid_order_id": "order_id IS NOT NULL",
    "valid_product_id": "product_id IS NOT NULL",
    "valid_return_status": (
        "return_status IN ('pending', 'refund completed', 'rejected',"
        " 'approved')"
    ),
    "valid_return_reason": (
        "return_reason IN ('quality issue', 'size issue', 'product damaged',"
        " 'changed mind', 'wrong product', 'other', 'late delivery', 'product"
        " not as expected')"
    ),
    "non_negative_refund": "refund_amount >= 0",
}

# ==> PAYMENTS EXPECTATIONS <==

PAYMENTS_WARN_EXPECTATIONS = {
    "valid_payment_status": "payment_status IN ('success', 'failed', 'not charged', 'refunded', 'pending')",
    "valid_payment_id": "payment_id IS NOT NULL",
    "valid_order_id": "order_id IS NOT NULL",
    "valid_payment_method": "payment_method IN ('upi','net banking','debit card','credit card','cash on delivery','pay later','gift card','wallet', 'cardless emi', 'emi')",
    "non_negative_payment_amount": "payment_amount >= 0",
    "non_negative_transaction_fee":"payment_transaction_fee >= 0",
    "logical_payment_refund": "payment_refund_amount IS NULL OR payment_refund_amount <= payment_amount",
}

# ==> SHIPMENTS EXPECTATIONS <==

SHIPMENTS_WARN_EXPECTATIONS = {
    "valid_shipment_id": "shipment_id IS NOT NULL",
    "valid_delivery_status": "shipment_delivery_status IS NULL OR shipment_delivery_status IN ('delivered', 'delivered then returned', 'cancelled in transit')",
    "valid_shipment_method": "shipment_method IS NULL OR shipment_method IN ('same-day','standard','next-day','express','economy/surface')",
    "logical_shipping_dates": "shipment_actual_delivery_date IS NULL OR shipment_actual_delivery_date >= shipment_dispatch_date",

}

# ==> CAMPAIGNS <==

# 1. Target Streaming Table for Silver Campaigns
dp.create_streaming_table(
    name=f"{target_schema}.silver_campaigns",
    comment="Consolidated campaign metadata and performance metrics (SCD Type 1)",
    table_properties={
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
    },
    cluster_by=["campaign_id"],
)


# 2. Read Bronze via CDF

@dp.temporary_view(name="stg_bronze_campaigns_cdc")
@dp.expect_all(CAMPAIGNS_WARN_EXPECTATIONS)
def stg_bronze_campaigns_cdc():
    bronze_campaigns = (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.bronze_kaggle_ecom_marketing_campaigns")
        # Filter out pre-images to process only new states or deletes
        .filter(
            F.col("_change_type").isin(["insert", "update_postimage"])
        )
    )

    return (
        bronze_campaigns.transform(lambda df: clean_id_col(df, "campaign_id"))
        .transform(clean_string_cols)
        .select(
            # Schema attributes aligned with silver_campaigns definition
            F.col("campaign_id"),  
            F.col("campaign_name"), 
            F.col("channel").alias("campaign_channel"),  
            F.to_date(F.col("campaign_start_date")).alias("campaign_start_date"),  
            F.to_date(F.col("campaign_end_date")).alias("campaign_end_date"),  
            F.col("campaign_type"),  
            F.col("target_segment").alias(
                "campaign_target_segment"
            ),  
            F.col("discount_percentage").alias(
                "campaign_discount_pct"
            ),  
            F.col("conversions").alias("campaign_conversions"),  
            F.col("revenue_generated").alias("campaign_revenue"),  
            F.col("impressions").alias("campaign_impressions"),  
            F.col("clicks").alias("campaign_clicks"),  
            F.col("campaign_cost"),  
            F.col("roi").alias("campaign_roi"),  
            # Required CDC Flow Metadata
            F.col("_commit_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation"),
        )
    )


# 3. Apply Changes in Place (SCD Type 1)
dp.create_auto_cdc_flow(
    target=f"{target_schema}.silver_campaigns",
    source="stg_bronze_campaigns_cdc",
    keys=["campaign_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "delete",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# ==> PAYMENTS <==

dp.create_streaming_table(
    name= f"{target_schema}.silver_payments",
    comment="Consolidated payment metadata and performance metrics (SCD Type 1)",
    table_properties={
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
    },
    cluster_by=["payment_id"],
)

@dp.temporary_view(name="stg_bronze_payments_cdc")
@dp.expect_all(PAYMENTS_WARN_EXPECTATIONS)
def stg_bronze_payments_cdc():
    bronze_payments = (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.bronze_kaggle_ecom_payments")
        .filter(
            F.col("_change_type").isin(["insert", "update_postimage"])
        )
    )

    return (
            bronze_payments
            .transform(lambda df: clean_id_col(df, "payment_id"))
            .transform(lambda df: clean_id_col(df, "order_id"))
            .transform(clean_string_cols)
            .withColumn("payment_date", F.to_date(F.col("payment_date")))
            .select(
                F.col("payment_id"),
                F.col("order_id"),
                F.col("payment_date"),
                F.col("payment_method"),
                F.col("amount_paid").alias("payment_amount"),
                F.col("payment_status"),
                F.col("transaction_fee").alias("payment_transaction_fee"),
                F.col("refund_amount").alias("payment_refund_amount"),
                # Required CDC Flow Metadata
                F.col("_commit_timestamp").alias("change_timestamp"),
                F.col("_change_type").alias("operation"),
            )
        )

# 3. Apply Changes in Place (SCD Type 1)
dp.create_auto_cdc_flow(
    target=f"{target_schema}.silver_payments",
    source="stg_bronze_payments_cdc",
    keys=["payment_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "delete",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# ==> REVIEWS <==

dp.create_streaming_table(
    name = f"{target_schema}.silver_reviews",
    comment="Consolidated review metadata and performance metrics (SCD Type 1)",
    table_properties={
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
    },
    cluster_by=["review_id"],
)

@dp.temporary_view(name="stg_bronze_reviews_cdc")
@dp.expect_all(REVIEWS_WARN_EXPECTATIONS)
def stg_bronze_reviews_cdc():
    bronze_reviews = (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.bronze_kaggle_ecom_customer_reviews")
        .filter(F.col("_change_type").isin(["insert", "update_postimage", "delete"]))
    )

    return (
        bronze_reviews
        .transform(lambda df: clean_id_col(df, "review_id"))
        .transform(lambda df: clean_id_col(df, "order_id"))
        .transform(lambda df: clean_id_col(df, "customer_id"))
        .transform(lambda df: clean_id_col(df, "product_id"))
        .transform(clean_string_cols)
        .select(
            F.col("review_id"),
            F.col("order_id"),
            F.col("product_id"),
            F.col("customer_id"),
            F.to_date(F.col("review_date")).alias("review_date"),
            F.col("rating"),
            F.col("review_sentiment"),
            F.col("verified_purchase"),
            # Required CDC Flow Metadata
            F.col("_commit_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation"),
        )
    )

# 3. Apply Changes in Place (SCD Type 1)
dp.create_auto_cdc_flow(
    target=f"{target_schema}.silver_reviews",
    source="stg_bronze_reviews_cdc",
    keys=["review_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "delete",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# ==> RETURNS <==

dp.create_streaming_table(
    name = f"{target_schema}.silver_returns",
    comment="Consolidated return metadata and performance metrics",
    table_properties={
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
    },
    cluster_by=["return_id"],
)

@dp.temporary_view(name="stg_bronze_returns_cdc")
@dp.expect_all(RETURNS_WARN_EXPECTATIONS)
def stg_bronze_returns_cdc():
    bronze_returns = (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.bronze_kaggle_ecom_returns")
        .filter(F.col("_change_type").isin(["insert", "update_postimage", "delete"]))
    )

    return (
        bronze_returns
        .transform(lambda df: clean_id_col(df, "return_id"))
        .transform(lambda df: clean_id_col(df, "order_id"))
        .transform(lambda df: clean_id_col(df, "product_id"))
        .transform(lambda df: clean_id_col(df, "customer_id"))
        .transform(clean_string_cols)
        .select(
            F.col("return_id"),
            F.col("order_id"),
            F.col("product_id"),
            F.col("customer_id"),
            F.to_date(F.col("return_date")).alias("return_date"),
            F.col("return_reason"),
            F.col("refund_amount"),
            F.col("return_status"),
            F.col("_commit_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation"),
        )
    )

# 3. Apply Changes in Place (SCD Type 1)
dp.create_auto_cdc_flow(
    target=f"{target_schema}.silver_returns",
    source="stg_bronze_returns_cdc",
    keys=["return_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "delete",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# ==========================================
# APPEND-ONLY STREAMING OBT
# ==========================================

dp.create_streaming_table(
    name=f"{target_schema}.silver_obt_order_items",
    comment="Append-only line-item stream via Stream-Stream inner join and broadcast dimension lookups",
    table_properties={
        # "delta.appendOnly": "true",
        "delta.checkpointPolicy": "v2",
        "delta.columnMapping.mode": "name",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
        "delta.enableRowTracking": "true",
        "delta.enableDeletionVectors": "true",
    },
    spark_conf={
        "spark.sql.autoBroadcastJoinThreshold": "1G",
        "spark.sql.adaptive.coalescePartitions.parallelismFirst": "false",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "256M",
        "spark.sql.sources.partitionOverwrite": "dynamic",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "3",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "512M",
        "spark.sql.requireAllClusterKeysForCoPartition": "false",
        "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
        "spark.sql.sources.v2.bucketing.enabled": "true",
    },
    cluster_by=["order_id", "order_date", "customer_id", "product_id"],
)


@dp.temporary_view(name=f"stg_silver_obt_order_items")
@dp.expect_all(OBT_WARN_EXPECTATIONS)
def stg_silver_obt_order_items():
    # 1. STREAMING READ: Order Items (Reads newly appended records only)
    stream_order_items = (
        spark.readStream
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.bronze_kaggle_ecom_order_items")
        .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
        .transform(lambda df: clean_id_col(df, "order_item_id"))  #[cite: 2]
        .transform(lambda df: clean_id_col(df, "order_id"))  #[cite: 2]
        .transform(lambda df: clean_id_col(df, "product_id"))  #[cite: 2]
        .withColumn(
            "item_unit_cost", F.col("item_cost") / F.col("quantity")
        )  #[cite: 2]
        .transform(clean_string_cols)
        .select(
            F.col("order_item_id"),  #[cite: 2]
            F.col("order_id"),  #[cite: 2]
            F.col("product_id"),  #[cite: 2]
            F.col("quantity").alias("item_quantity"),  #[cite: 2]
            F.col("unit_price").alias("item_unit_price"),  #[cite: 2]
            F.col("item_unit_cost"),  #[cite: 2]
            F.col("discount_percentage").alias("item_discount_pct"),  #[cite: 2]


            F.col("_commit_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation")
        )
    )

    # 2. STREAMING READ: Orders (Reads newly appended records only)
    stream_orders = (
        spark.readStream
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.bronze_kaggle_ecom_orders")
        .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
        .transform(lambda df: clean_id_col(df, "order_id"))  #[cite: 2]
        .transform(lambda df: clean_id_col(df, "customer_id"))  #[cite: 2]
        .transform(lambda df: clean_id_col(df, "campaign_id"))  #[cite: 2]
        .transform(clean_string_cols)
        .withColumn("order_date", F.to_date(F.col("order_date")))  #[cite: 2]
        .withColumn(
            "order_coupon_code",
            F.coalesce(F.col("coupon_code"), F.lit("none")),
        )  
        .select(
            F.col("order_id"),  
            F.col("customer_id"),  
            F.col("campaign_id"),  
            F.to_date(F.col("order_date")).alias("order_date"),  
            F.col("order_time"),  
            F.col("order_status"),  
            F.col("order_coupon_code"),  
            F.col("delivery_state").alias(
                "shipment_delivery_state"
            ),  # User defined alias retained
            F.col("discount_percentage").alias("order_discount_pct"),  
            F.col("subtotal").alias("order_subtotal"),  
            F.col("shipping_fee").alias("order_shipping_fee"),  
            F.col("tax_amount").alias("order_tax_amount"),  
            F.col("final_amount").alias("order_final_amount"),
        )
    )

    # 3. STATIC READ: Customers (Snapshot lookup)
    static_customers = (
        spark.read.table(f"{source_schema}.bronze_kaggle_ecom_customers")
        .transform(lambda df: clean_id_col(df, "customer_id"))  #[cite: 2]
        .transform(clean_string_cols)
        .withColumn(
            "customer_age", F.col("age").try_cast("float").try_cast("int")
        ) 
        .withColumn(
            "age_grp_lw",
            F.split(F.col("age_group"), "-").getItem(0).cast("int"),
        ) 
        .withColumn(
            "age_grp_hg",
            F.split(F.col("age_group"), "-").getItem(1).cast("int"),
        ) 
        .select(
            F.col("customer_id"),  
            F.to_date(F.col("customer_signup_date")).alias("customer_signup_date"),  
            F.col("gender").alias("customer_gender"),  
            F.col("customer_age"),  
            F.col("age_grp_lw").alias("customer_age_grp_lw"),  
            F.col("age_grp_hg").alias("customer_age_grp_hg"),  
            F.col("state").alias("customer_state"),  
            F.col("city").alias("customer_city"),  
            F.col("pincode_prefix").alias("customer_pincode_prefix"),  
            F.col("customer_segment"),  
            F.col("preferred_device").alias(
                "customer_preferred_device"
            ),  
            F.col("preferred_payment_method").alias(
                "customer_preferred_payment_method"
            ),  
            F.col("acquisition_channel").alias(
                "customer_acquisition_channel"
            ),  
            F.col("last_order_date").alias("customer_last_order_date"),  
            F.col("customer_status"),  
            F.col("loyalty_tier").alias("customer_loyalty_tier"),  
        )
    )

    # 4. STATIC READ: Products (Snapshot lookup)
    static_products = (
        spark.read.table(f"{source_schema}.bronze_kaggle_ecom_products")
        .transform(lambda df: clean_id_col(df, "product_id"))  
        .transform(clean_string_cols)
        .withColumn(
            "_disc_clean", F.regexp_replace(F.col("discount_range"), r"%", "")
        )
        .withColumn(
            "product_discount_lw",
            F.split(F.col("_disc_clean"), "-").getItem(0).cast("double"),
        )  
        .withColumn(
            "product_discount_hg",
            F.split(F.col("_disc_clean"), "-").getItem(1).cast("double"),
        )  
        .select(
            F.col("product_id"),  
            F.col("product_name"),  
            F.col("brand").alias("product_brand"),  
            F.col("cost_price").alias("product_cost_price"),
            F.col("product_discount_lw"),  
            F.col("product_discount_hg"),  
            F.col("stock_quantity").alias("product_stock_quantity"),  
            F.to_date(F.col("product_launch_date")).alias("product_launch_date"),  
            F.col("product_type"),  
            F.col("category").alias("product_category_name"),  
            F.col("subcategory").alias("product_subcategory_name"),  
            F.col("return_rate_baseline").alias(
                "product_return_rate_baseline"
            ),  
        )
    )

    # 5. STREAM-STREAM INNER JOIN (Without watermarks)
    items_joined_orders = stream_order_items.alias("oe").join(
        stream_orders.alias("o"),
        F.col("oe.order_id") == F.col("o.order_id"),
        "inner",
    )

    # 6. STREAM-STATIC BROADCAST JOINS
    return (
        items_joined_orders.join(
            F.broadcast(static_customers).alias("c"),
            F.col("o.customer_id") == F.col("c.customer_id"),  
            "left",
        )
        .join(
            F.broadcast(static_products).alias("pr"),
            F.col("oe.product_id") == F.col("pr.product_id"),  
            "left",
        )
        .select(
            # Keys & IDs
            F.col("oe.order_item_id"),  
            F.col("oe.order_id"),  
            F.col("oe.product_id"),  
            F.col("c.customer_id"),  
            F.col("o.campaign_id"),  
            # Item Metrics
            F.col("oe.item_quantity"),  
            F.col("oe.item_unit_price"),  
            F.col("oe.item_unit_cost"),  
            F.col("oe.item_discount_pct"),
            F.col("oe.change_timestamp"),
            F.col("oe.operation"),  
            # Order Context
            F.to_date(F.col("o.order_date")).alias("order_date"),  
            F.col("o.order_time"),  
            F.col("o.order_status"),  
            F.col("o.order_coupon_code"),  
            F.col("o.order_discount_pct"),  
            F.col("o.order_subtotal"),  
            F.col("o.order_shipping_fee"),  
            F.col("o.order_tax_amount"),  
            F.col("o.order_final_amount"),  
            F.col("o.shipment_delivery_state"),
            # Customer Context
            F.col("c.customer_signup_date"),  
            F.col("c.customer_gender"),  
            F.col("c.customer_age"),  
            F.col("c.customer_age_grp_lw"),  
            F.col("c.customer_age_grp_hg"),  
            F.col("c.customer_preferred_device"),  
            F.col("c.customer_preferred_payment_method"),  
            F.col("c.customer_acquisition_channel"),  
            F.col("c.customer_segment"),  
            F.col("c.customer_status"),  
            F.col("c.customer_last_order_date"),  
            F.col("c.customer_loyalty_tier"),  
            F.col("c.customer_city"),  
            F.col("c.customer_state"),  
            F.col("c.customer_pincode_prefix"),  
            # Product Context
            F.col("pr.product_name"),  
            F.col("pr.product_brand"),  
            F.col("pr.product_discount_lw"),  
            F.col("pr.product_discount_hg"),  
            F.col("pr.product_stock_quantity"),  
            F.col("pr.product_launch_date"),  
            F.col("pr.product_type"),  
            F.col("pr.product_category_name"),  
            F.col("pr.product_subcategory_name"),  
        )
    )

dp.create_auto_cdc_flow(
    target=f"{target_schema}.silver_obt_order_items",
    source="stg_silver_obt_order_items",
    keys=["order_item_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "delete",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)

# ==> SHIPMENTS <==

dp.create_streaming_table(
    name= f"{target_schema}.silver_shipments",
    comment="Consolidated shipment metadata and performance metrics (SCD Type 1)",
    table_properties={
        "delta.autoOptimize.autoCompact": "auto",
        "delta.enableChangeDataFeed": "true",
        "delta.enableRowTracking": "true",
        "delta.enableDeletionVectors": "true"

    },
    cluster_by=["shipment_id"],
)

@dp.temporary_view(name="stg_bronze_shipments_cdc")
@dp.expect_all(SHIPMENTS_WARN_EXPECTATIONS)
def stg_bronze_shipments_cdc():
    warehouse_mapping = F.create_map([
        F.lit("delhi-ncr (gurugram)"),
        F.lit("haryana"),
        F.lit("mumbai"),
        F.lit("maharashtra"),
        F.lit("ahmedabad"),
        F.lit("gujarat"),
        F.lit("chennai"),
        F.lit("tamil nadu"),
        F.lit("bengaluru"),
        F.lit("karnataka"),
        F.lit("kolkata"),
        F.lit("west bengal"),
        F.lit("hyderabad"),
        F.lit("telangana"),
    ])

    silver_shipments= (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table(f"{source_schema}.bronze_kaggle_ecom_shipments")
        .filter(
            F.col("_change_type").isin(["insert", "update_postimage", "delete"])
        )
        .transform(lambda df: clean_id_col(df, "shipment_id"))
        .transform(lambda df: clean_id_col(df, "order_id"))
        .transform(clean_string_cols)
        .withColumn(
            "shipment_warehouse_state",
            F.coalesce(
                warehouse_mapping[F.col("warehouse_city")],
                F.lit("unknown/unassigned"),
            ),
        )
        .select(
            F.col("shipment_id"),
            F.col("order_id"),
            F.col("warehouse_city").alias("shipment_warehouse_city"),
            F.col("shipment_warehouse_state"),
            F.col("delivery_city").alias("shipment_delivery_city"),
            F.col("shipping_method").alias("shipment_method"),
            F.to_date(F.col("dispatch_date")).alias("shipment_dispatch_date"),
            F.to_date(F.col("expected_delivery_date")).alias("shipment_expected_delivery_date"),
            F.to_date(F.col("actual_delivery_date")).alias("shipment_actual_delivery_date"),
            F.col("delivery_status").alias("shipment_delivery_status"),
            F.col("delivery_days").cast("int").alias("shipment_delivery_days"),
            F.col("delayed_flag").alias("shipment_delayed_flag"),
            F.col("_commit_timestamp").alias("change_timestamp"),
            F.col("_change_type").alias("operation"),
        )
    )
    order_state_map = (
        spark.read.format("delta")
        .table(f"{source_schema}.bronze_kaggle_ecom_orders")
        .transform(lambda df: clean_id_col(df, "order_id"))
        .select(
            F.col("order_id"), 
            F.col("delivery_state").alias("shipment_delivery_state")
        )
    )

    return (
        silver_shipments.alias("sh").join(order_state_map.alias("osm"), F.col("sh.order_id") == F.col("osm.order_id"), "inner").select("sh.*", "osm.shipment_delivery_state")
    )

# 3. Apply Changes in Place (SCD Type 1)
dp.create_auto_cdc_flow(
    target=f"{target_schema}.silver_shipments",
    source="stg_bronze_shipments_cdc",
    keys=["shipment_id"],
    sequence_by=F.col("change_timestamp"),
    apply_as_deletes=F.col("operation") == "delete",
    stored_as_scd_type=1,
    except_column_list=["operation", "change_timestamp"],
)
