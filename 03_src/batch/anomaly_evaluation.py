from pyspark.sql import functions as F


def evaluate_detector(

    detected,

    ground_truth,

    prediction_column,

    truth_type,

    detector_name

):

    labels = (

        ground_truth.filter(

            F.col("type") == truth_type

        )

        .select("event_id")

        .distinct()

        .withColumn("actual", F.lit(1))

    )

    predictions = detected.select(

        "event_id",

        F.coalesce(

            F.col(prediction_column),

            F.lit(False)

        ).cast("int").alias("predicted")

    )

    comparison = (

        predictions.join(

            labels,

            on="event_id",

            how="full"

        )

        .fillna({

            "predicted": 0,

            "actual": 0

        })

    )

    stats = comparison.agg(

        F.sum(

            F.when(

                (F.col("actual") == 1)

                & (F.col("predicted") == 1),

                1

            ).otherwise(0)

        ).alias("tp"),

        F.sum(

            F.when(

                (F.col("actual") == 0)

                & (F.col("predicted") == 1),

                1

            ).otherwise(0)

        ).alias("fp"),

        F.sum(

            F.when(

                (F.col("actual") == 1)

                & (F.col("predicted") == 0),

                1

            ).otherwise(0)

        ).alias("fn"),

        F.sum(

            F.when(

                (F.col("actual") == 0)

                & (F.col("predicted") == 0),

                1

            ).otherwise(0)

        ).alias("tn")

    ).first().asDict()

    tp = stats["tp"]
    fp = stats["fp"]
    fn = stats["fn"]

    precision = tp / (tp + fp) if tp + fp else 0.0

    recall = tp / (tp + fn) if tp + fn else 0.0

    f1 = (

        2 * precision * recall
        / (precision + recall)

        if precision + recall

        else 0.0

    )

    return {

        "detector": detector_name,

        "truth_type": truth_type,

        **stats,

        "precision": precision,

        "recall": recall,

        "f1_score": f1

    }