import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{array, broadcast, col, concat_ws, desc, explode, floor, lit, rand}



object  seven {

  def main(args: Array[String]): Unit = {


    val sc=new SparkContext("local[*]","karthik")

    val rdd1=sc.textFile("C:/Users/Karthik Kondpak/Desktop/sep21.txt")

    val rdd2=rdd1.flatMap(x=>x.split(" "))

    val rdd3=rdd2.map(x=>(x,1))

    val rdd4=rdd3.reduceByKey((x,y)=>x+y)

    val rdd5=rdd4.sortBy(x=>x._2,false)

    rdd5.take(1).foreach(println)

//    rdd4.take(2).foreach(println)
////
////    print(rdd4.count())
//
//
  scala.io.StdIn.readInt()




//
//        val spark = SparkSession.builder()
//          .appName("TwoPhaseSalting")
//          .master("local[*]")
//          .getOrCreate()
//
//        import spark.implicits._
//
//
//
//        val skewedData = List(
//          ("USA", "txn1"),
//          ("USA", "txn2"),
//          ("USA", "txn3"),
//          ("INDIA", "txn4"),
//          ("INDIA", "txn5"),
//          ("FRANCE", "txn6")
//        )
//        val skewedDF = skewedData.toDF("country", "txn_id")
//
//
//
//
//        val nonSkewedData = List(
//          ("USA", "north_america"),
//            ("INDIA", "asia"),
//            ("FRANCE", "europe")
//          )
//        val nonSkewedDF = nonSkewedData.toDF("country", "region")
//
//
//
//
//
//
//        val skewedSalted = skewedDF.withColumn("salt", floor(rand() * 10)) // random salt [0..9]
//
//
////    val nonskewedSalted = nonSkewedDF.withColumn("salt", floor(rand() * 10))
////
////       nonskewedSalted.show()
//
//
//
////
////        --------------------------------
////        Step 2: Expand Non-Skewed Table with all salts
////          --------------------------------
//        val saltValues = (0 until 10).map(lit(_)) // 0–9
//
//
//        val nonSkewedExpanded = nonSkewedDF.withColumn("salt", explode(array(saltValues: _*)))
//
////      nonSkewedExpanded.show(40)
//
//
////        --------------------------------
////        Step 3: Join on (country, salt)
////        --------------------------------
//        val joined = skewedSalted
//          .join(nonSkewedExpanded, Seq("country", "salt"), "inner")
//
//         joined.show()
//
//
////        --------------------------------
////        Step 4: Drop salt to restore original schema
////          --------------------------------
//        val result = joined.drop("salt")
//
////        result.show(false)



























    //    val sparkconf = new SparkConf()
//    sparkconf.set("spark.app.name", "spark-program")
//    sparkconf.set("spark.master", "local[*]")
//    sparkconf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
//    sparkconf.set("spark.kryo.registrationRequired", "false")
//    sparkconf.set("spark.sql.join.preferSortMergeJoin","false")
//    sparkconf.set("spark.sql.autoBroadcastJoinThreshold","-1")
//    sparkconf.set("spark.sql.join.forceApplyShuffledHashJoin", "true")
//
//    val spark = SparkSession.builder()
//      .config(sparkconf)
//      .getOrCreate()


//    val input = args(0)
//
//    val output = args(1)

//
//    val df1 = spark.read.
//      format("csv")
//      .option("header", "true")
//      .option("path", "C:/Users/Karthik Kondpak/Documents/orders.csv")
//      .load()
//
//
//    df1.show()
//
//
//
//    val df2 = spark.read.
//      format("csv")
//      .option("header", "true")
//      .option("path", "C:/Users/Karthik Kondpak/Downloads/skew_orders_15000_skewed.csv")
//      .load()
//
//
//    df2.show()


//   import spark.implicits._
//
//
//    val df1 = spark.range(1, 1000).toDF("id1")    // small
//    val df2 = spark.range(1, 1000000).toDF("id2") // larger
//
//    spark.conf.set("spark.sql.join.preferSortMergeJoin", false)
//    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
//
//    val joined = df1.join(df2, $"id1" === $"id2")
//    joined.explain(true)    // should show ShuffledHashJoin







//
//    import org.apache.spark.sql.SparkSession
//    import org.apache.spark.sql.functions._
//
//    val spark = SparkSession.builder()
//      .appName("SkewnessExample")
//      .getOrCreate()

//    val df2 = spark.read.
//            format("csv")
//            .option("header", "true")
//            .option("path", "C:/Users/Karthik Kondpak/Downloads/skew_orders_15000_skewed.csv")
//            .load()
//
//
//    df2.show(10, truncate = false)
//
//    // Trigger shuffle to see skewness
//    val grouped = df2.groupBy("customer_id").count()
//
//    // Show results (this will trigger execution)
//    grouped.orderBy(org.apache.spark.sql.functions.desc("count")).show(20, truncate = false)




//    val data = List(
//      ("Karthik", "Prathi", "Hyderabad"),
//      ("Karthik", null, "Bangalore"),
//      (null, "Prathi", "Chennai")
//    )
//
//    val df = data.toDF("first_name", "last_name", "city")
//
//    // Using concat_ws with space as separator
//    val result = df.withColumn("full_info", concat_ws("-", col("first_name"), col("last_name"), col("city")))
//
//    result.show(false)
//
//
//
//
//
// val arr=Array(10,20,30,40,50,60,70,80)
//
//
//    print(arr)








//    // Small lookup DataFrame
//    val lookupData = Seq(
//      (1, "Customer-1"),
//      (2, "Customer-2"),
//      (3, "Customer-3"),
//      (4, "Customer-4"),
//      (5, "Customer-5"),
//      (6, "Customer-6"),
//      (7, "Customer-7"),
//      (8, "Customer-8"),
//      (9, "Customer-9"),
//      (10, "Customer-10")
//    )
//
//    val lookupDF = spark.createDataFrame(lookupData).toDF("customer_id", "customer_name")
//
//    // Join on skewed column
//    val result = df.join(lookupDF, Seq("customer_id"), "inner")

    // Wide aggregation to trigger shuffle
//    result.groupBy("customer_name").count().show()



//   scala.io.StdIn.readInt(
//
//    )



    //        val df2 = spark.read.
//          format("csv")
//          .option("header", "true")
//          .option("path", input)
//          .load()
//
//
//
//
//
//
//    df2.write.format("orc")
//      .option("header", "true")
//      .option("path", output)
//      .save()

//    val df2 = spark.read.
//      format("csv")
//      .option("header", "true")
//      .option("path", input)
//      .load()
//



  }
}