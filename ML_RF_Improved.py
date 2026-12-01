import os
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SessionPurchaseForecast").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
events = (spark.read.csv(os.getenv("ECOMMERCE_CSV", "gs://ecommerce-data-bucket-test/2019-Oct.csv"),
                         header=True, inferSchema=False)
          .withColumn("price", F.col("price").cast("double"))
          .withColumn("ts", F.unix_timestamp("event_time", "yyyy-MM-dd HH:mm:ss 'UTC'"))
          .dropna(subset=["user_session", "ts", "event_type"]))
# Score each view or cart event using only attributes known at that moment.
future = Window.partitionBy("user_session").orderBy("ts").rangeBetween(1, 1800)
examples = (events.withColumn("label", F.coalesce(
    F.max((F.col("event_type") == "purchase").cast("int")).over(future), F.lit(0)))
    .filter(F.col("event_type").isin("view", "cart"))
    .withColumn("hour", F.hour(F.from_unixtime("ts")))
    .withColumn("day_of_week", F.dayofweek(F.from_unixtime("ts")))
    .dropna(subset=["price"])
)
end = events.agg(F.max("ts")).first()[0]
cutoff = end - 7 * 86400
train = examples.filter(F.col("ts") < cutoff - 1800)
test = examples.filter((F.col("ts") >= cutoff) & (F.col("ts") <= end - 1800))
indexers = [StringIndexer(inputCol=c, outputCol=c+"_index", handleInvalid="keep",
                          stringOrderType="frequencyDesc") for c in ["event_type"]]
features = VectorAssembler(inputCols=["price", "hour", "day_of_week", "event_type_index"],
                           outputCol="features")
model = Pipeline(stages=indexers + [features, RandomForestClassifier(
    numTrees=100, maxDepth=10, seed=42)]).fit(train)
predictions = model.transform(test).cache()
print("Test event count and purchase prevalence")
predictions.agg(F.count("*").alias("events"), F.avg("label").alias("prevalence")).show()
for metric in ["areaUnderROC", "areaUnderPR"]:
    print(metric, BinaryClassificationEvaluator(metricName=metric).evaluate(predictions))
predictions.groupBy("label", "prediction").count().orderBy("label", "prediction").show()
