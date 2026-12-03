from pyspark import pipelines as dp 
from pyspark.sql.functions import*
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructType, StructField 

file_source = "health_lifestyle_city_2021.golddata.healthy_lifestyle_city_2021"

column_mapping_props = {
    "delta.columnMapping.mode": "name",
    "delta.minReaderVersion": "2",
    "delta.minWriterVersion": "5",
}

@dp.table(
    name="health_lifestyle_city_2021.rawdata.raw_data",
    table_properties=column_mapping_props,
)
def raw_data():
    return(
        spark.readStream.table(file_source)
    )

@dp.materialized_view(
    name="health_lifestyle_city_2021.default.silver_data",
    table_properties=column_mapping_props,
)
def silver_data():
    return(
        spark.read.table("health_lifestyle_city_2021.rawdata.raw_data")
    )
@dp.materialized_view(
    name="health_lifestyle_city_2021.pipelinegold.healthy_lifestyle_city_2021",
    table_properties=column_mapping_props,
)
def gold_data_new():
    return(
        spark.read.table("health_lifestyle_city_2021.default.silver_data")
    )
