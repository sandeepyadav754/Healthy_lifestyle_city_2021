# Databricks notebook source
from pyspark.sql import SparkSession 
from pyspark.sql.functions import*

# COMMAND ----------

df=spark.read.csv("/Volumes/health_lifestyle_city_2021/rawdata/x1/healthy_lifestyle_city_2021.csv",header=True)

# COMMAND ----------

df.display()

# COMMAND ----------

df.filter(col("Rank").isNull()).display()

# COMMAND ----------

df.select("City").display()
# COMMAND ----------

df.filter(col("Sunshine hours(City)").isNull()).tisplay()

# COMMAND ---------

df.filter(col("Obesity levels(Country)").isNull()).display()
# COMMAND ----------

df.filter(col("Cost of a monthly gym membership(City)").isNull()).display()
# COMMAND -----------

df.filter(col("Outdoor activities(City)").isNull()).display()

# COMMAND ----------

df.filter(col("Pollution(Index score) (City)").isNull()).display()

# COMMAND ----------

df.dropDuplicates(["Outdoor activities(City)"]).display()
# COMMAND ----------

df.dropDuplicates(["Pollution(Index score) (City)"]).display()

# COMMAND ----------

df.dropDuplicates(["Cost of a monthly gym membership(City)"]).display()

# COMMAND ----------

df.distinct().display()

# COMMAND ----------

df.dropna("all").display()

# COMMAND ----------

df.dropna("any").display()

# COMMAND ----------

df.fillna("0").display()

# COMMAND ----------

df.groupby("City").count().display()

# COMMAND ----------

df.groupby("Pollution(Index score) (City)").sum().display()

# COMMAND ----------

df.groupby("Obesity levels(Country)").avg().display()

# COMMAND -----------

df1 = df.select("City", "Sunshine hours(City)")
df.join(df1, "City", "inner").display()

# COMMAND ----------

df1.display()

# COMMAND ----------

df.display()

# COMMAND ----------

df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("delta.columnMapping.mode", "name") \
    .saveAsTable("health_lifestyle_city_2021.golddata.healthy_lifestyle_city_2021")