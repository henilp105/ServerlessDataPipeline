"""
AWS Glue ETL Job
----------------
This script reads raw YouTube statistics from the Glue Catalog,
applies transformations (schema mapping, choice resolution, null dropping),
and writes the cleansed data back to S3 in Parquet format partitioned by region.
"""

import sys
from awsglue.transforms import ApplyMapping, ResolveChoice, DropNullFields
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame


# -------------------- Configurations --------------------
DATABASE_NAME = "db_youtube_raw"
TABLE_NAME = "raw_statistics"
PREDICATE_PUSHDOWN = "region in ('ca','gb','us')"

OUTPUT_S3_PATH = (
    "s3://de-on-youtube-cleansed-useast1-dev/youtube/raw_statistics/"
)
PARTITION_KEYS = ["region"]

MAPPINGS = [
    ("video_id", "string", "video_id", "string"),
    ("trending_date", "string", "trending_date", "string"),
    ("title", "string", "title", "string"),
    ("channel_title", "string", "channel_title", "string"),
    ("category_id", "long", "category_id", "long"),
    ("publish_time", "string", "publish_time", "string"),
    ("tags", "string", "tags", "string"),
    ("views", "long", "views", "long"),
    ("likes", "long", "likes", "long"),
    ("dislikes", "long", "dislikes", "long"),
    ("comment_count", "long", "comment_count", "long"),
    ("thumbnail_link", "string", "thumbnail_link", "string"),
    ("comments_disabled", "boolean", "comments_disabled", "boolean"),
    ("ratings_disabled", "boolean", "ratings_disabled", "boolean"),
    ("video_error_or_removed", "boolean", "video_error_or_removed", "boolean"),
    ("description", "string", "description", "string"),
    ("region", "string", "region", "string"),
]


"""Main ETL process."""

# -------------------- Job Initialization --------------------
args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# -------------------- Data Extraction --------------------
datasource = glue_context.create_dynamic_frame.from_catalog(
    database=DATABASE_NAME,
    table_name=TABLE_NAME,
    transformation_ctx="datasource",
    push_down_predicate=PREDICATE_PUSHDOWN,
)

# -------------------- Transformations --------------------
mapped_frame = ApplyMapping.apply(
    frame=datasource, mappings=MAPPINGS, transformation_ctx="applymapping"
)

resolved_frame = ResolveChoice.apply(
    frame=mapped_frame,
    choice="make_struct",
    transformation_ctx="resolvechoice",
)

cleansed_frame = DropNullFields.apply(
    frame=resolved_frame, transformation_ctx="dropnullfields"
)

# Optimize file output (reduce small files)
coalesced_df = cleansed_frame.toDF().coalesce(1)
final_dynamic_frame = DynamicFrame.fromDF(
    coalesced_df, glue_context, "final_output"
)

# -------------------- Data Load --------------------
glue_context.write_dynamic_frame.from_options(
    frame=final_dynamic_frame,
    connection_type="s3",
    connection_options={"path": OUTPUT_S3_PATH, "partitionKeys": PARTITION_KEYS},
    format="parquet",
    transformation_ctx="datasink",
)

# -------------------- Job Commit --------------------
job.commit()

