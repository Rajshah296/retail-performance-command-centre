from pyspark.sql.types import *
import pyspark.sql.functions as F
from pyspark import pipelines as dp


target_schema = spark.conf.get("pipeline.bronze_schema_param")

def load_bronze(src, table_name, table_schema):

    dp.create_streaming_table(
        name = f"{target_schema}.bronze_{src}_{table_name}",
        table_properties = {
            "delta.columnMapping.mode": "name",
            "delta.autoOptimize.autoCompact": "auto",
            "delta.enableTypeWidening": "true",
            "delta.checkpointPolicy": "v2",
            "delta.appendOnly": "false",
            "delta.enableRowTracking": "true",
            "delta.enableDeletionVectors": "true",
            "delta.enableChangeDataFeed": "true",
            "pipelines.reset.allowed": "false"
        },
        cluster_by = ["_ingestion_date"]

    )
    @dp.append_flow(
        name = f"load_bronze_{table_name}",
        target = f"{target_schema}.bronze_{src}_{table_name}"
    )
    def load_bronze_table():

        table_df = (
            spark.readStream\
            .format("cloudFiles")\
            .option("cloudFiles.format", "csv")\
            .option("cloudFiles.schemaEvolutionMode", "addNewColumnsWithTypeWidening")\
            .option("cloudFiles.schemaHints", table_schema)\
            .option("rescuedDataColumn", "_rescue_data")\
            .option("header","true")\
            .option("cloudFiles.maxFilesPerTrigger", 1000)\
            .load(f"/Volumes/dev_retail_catalog/landing_layer/raw/{src}/{table_name}/")\
            .select(
                "*",
                F.current_date().alias("_ingestion_date"),
                F.col("_metadata.file_name").alias("_source_file_name"),
                F.col("_metadata.file_path").alias("_source_file_path"),
                F.col("_metadata.file_modification_time").alias("_source_file_modification_time")
            )
        )
        return table_df


if __name__ == '__main__':

    target_src = "kaggle_ecom"

    customers_schema = "customer_id STRING, customer_signup_date DATE, gender STRING, age_group STRING, state STRING, city STRING, pincode_prefix STRING, customer_segment STRING, preferred_device STRING, preferred_payment_method STRING, acquisition_channel STRING, total_orders INT, total_spend FLOAT, last_order_date DATE, average_order_value FLOAT, customer_status STRING, loyalty_tier STRING"

    customer_reviews_schema = "review_id STRING, order_id STRING, customer_id STRING, product_id STRING, review_date DATE, rating INT, review_sentiment STRING, verified_purchase STRING"

    marketing_campaigns_schema = "campaign_id STRING, campaign_name STRING, channel STRING, campaign_start_date DATE, campaign_end_date DATE, campaign_type STRING, target_segment STRING, discount_percentage FLOAT, conversions INT, revenue_generated FLOAT, impressions  INT, clicks INT, campaign_cost FLOAT, roi FLOAT"

    order_items_schema = "order_item_id STRING, order_id STRING, product_id STRING, quantity INT, unit_price FLOAT, discount_percentage FLOAT, item_revenue FLOAT, item_cost FLOAT, profit FLOAT"

    orders_schema = "order_id STRING, customer_id STRING, order_date DATE, order_time STRING, order_status STRING, shipping_method STRING, delivery_city STRING, delivery_state STRING, coupon_code STRING, discount_percentage FLOAT, marketing_channel STRING, subtotal FLOAT, shipping_fee FLOAT, tax_amount FLOAT, final_amount FLOAT, campaign_id STRING"

    products_schema = "product_id STRING, product_name STRING, category STRING, subcategory STRING, brand STRING, price FLOAT, cost_price FLOAT, discount_range STRING, rating_average FLOAT, rating_count INT, stock_quantity INT, product_launch_date DATE, product_type STRING, return_rate_baseline FLOAT"

    payments_schema = "payment_id STRING, order_id STRING, payment_date DATE, payment_method STRING, payment_status STRING, amount_paid FLOAT, transaction_fee FLOAT, refund_amount FLOAT"

    shipments_schema = "shipment_id STRING, order_id STRING, warehouse_city STRING, delivery_city STRING, shipping_method STRING, dispatch_date DATE, expected_delivery_date DATE, actual_delivery_date DATE, delivery_days FLOAT, delivery_status STRING, delayed_flag INT"

    returns_schema = "return_id STRING, order_id STRING, customer_id STRING, product_id STRING, return_date DATE, return_reason STRING, refund_amount FLOAT, return_status STRING"

    load_bronze(target_src, "customers", customers_schema)
    load_bronze(target_src, "customer_reviews", customer_reviews_schema)
    load_bronze(target_src, "marketing_campaigns", marketing_campaigns_schema)
    load_bronze(target_src, "order_items", order_items_schema)
    load_bronze(target_src, "orders", orders_schema)
    load_bronze(target_src, "products", products_schema)
    load_bronze(target_src, "payments", payments_schema)
    load_bronze(target_src, "shipments", shipments_schema)
    load_bronze(target_src, "returns", returns_schema)