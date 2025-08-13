from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor

class MLPipeline:
    def train_model(self, df):
        feature_cols = ["feature1", "feature2", "feature3"]
        assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
        rf = RandomForestRegressor(featuresCol="features", labelCol="label")
        
        pipeline = Pipeline(stages=[assembler, rf])
        model = pipeline.fit(df)
        return model