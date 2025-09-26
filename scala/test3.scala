import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._



object test3 {


  def cleanData(df: DataFrame): DataFrame = {
    df.withColumn("name_cleaned", initcap(col("name")))
      .filter(col("age").isNotNull && col("age") > 18)

  }


  def salaryCategory(df: DataFrame): DataFrame =
    df.withColumn("salary_category",
      when(col("salary") >= 100000, "High")
        .when(col("salary") >= 50000, "Medium")
        .otherwise("Low")
    )




  def main(args:Array[String]):Unit={


    val spark=SparkSession.builder()
      .appName("spark-program")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    val df=List(("john",56),("vinay",67)).toDF("name","age")

    cleanData(df).show()


    val data=List((1,"mohan",15000),(2,"vinay",56000),(3,"vijay",4000))
      .toDF("id","name","salary")

    salaryCategory(data).show()

  }

}
