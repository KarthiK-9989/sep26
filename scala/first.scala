//
//
//
//
//
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession, functions}
import org.apache.spark.sql.functions.{abs, ascii, base64, ceil, coalesce, col, concat, count, current_date, date_format, datediff, dayofmonth, desc, floor, format_string, initcap, instr, lag, lead, lit, lower, lpad, ltrim, month, pow, rank, regexp_extract, regexp_replace, round, row_number, rpad, rtrim, split, sqrt, substring, substring_index, sum, to_date, to_timestamp, translate, trim, unbase64, upper, when, year}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.{SparkConf, SparkContext}
//
//import java.sql.Date
////
////
////class Queue[T]{
////
////  private var elements:List[T]=List.empty
////
////
////  def isEmpty:Boolean={
////    elements.isEmpty
////  }
////
////
//////  def push(data:T):Unit={
//////
//////    elements=data::elements
//////
////////    print(elements)
//////  }
//////
//////
//////
//////
//////  def pop():Option[T]= {
//////
//////    if (isEmpty) {
//////      None
//////    }
//////    else {
//////
//////      val top = elements.head
//////      elements = elements.tail
//////
//////      Some(top)
//////
//////    }
//////  }
//////
//////    def peek():Option[T]={
//////      if (isEmpty) {
//////        None
//////      }
//////      else {
//////        Some(elements.head)
//////      }
//////
//////    }
////
////
////  def Enqueue(data:T):Unit={
////
////    elements=elements:+data
////
////
////  }
////
////
////  def Dequeue():Option[T]= {
////
////    if (isEmpty) {
////      None
////    }
////    else {
////
////      val front = elements.head
////      elements = elements.tail
////      print(elements)
////
////      Some(front)
////
////    }
////  }
////
////  def peek():Option[T]={
////    if (isEmpty) {
////      None
////    }
////    else {
////      Some(elements.head)
////    }
////
////  }
////
////
////}
////
////
//// case class info(a:Int,b:Int){
////
////
////  var x=10
////
////  var y=20
////
////
////}
//
////class A{
////
////
////def sum(a:Int,b:Int):Int={
////
////
////  var c=a+b
////
////    c
////
////}
////
////  def div(x:Int,y:Int)={
////
////    var res=x/y
////    res
////
////  }
////
////}
////
////
////class B {
////
////  def sum(a:Int,b:Int):Int={
////
////
////    var c=a+b
////
////    c
////
////  }
////
////
////  def multiply(x:Int,y:Int)={
////
////    var res=x*y
////    res
////
////  }
////
////}
////
////class C extends A,B{
////
////  print("am class C")
////
////}
//
//
//
//
////  class A{
////
//// def sum(a:Int,B:Int)={
////
////   print(" am sum function")
////
////
////  }
////
////
//////  def multiply(a:Int,b:Int);
////
////
////}
//
////class B extends A{
////
////
////  private def multiply(a:Int,b:Int)={
////    print(" am multiply function")
////  }
////
////
////
////}
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
object B {

  def main(args: Array[String]): Unit = {

    var sum = 0;

    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name", "spark-program")
    sparkconf.set("spark.master", "local[*]")
    sparkconf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    sparkconf.set("spark.kryo.registrationRequired", "false")

    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()


    val input = args(0)

    val ouput = args(1)


    val df1 = spark.read.
      format("csv")
      .option("header", "true")
      .option("path", input)
      .load()


    df1.show()


  }
}
//
////    import spark.implicits._
////
////   val olddata=List(
////     (1,"karthik","karthik.old@gmail.com"),
////     (2,"veeer","veer@gmail.com")
////   ,(3,"veena","veena@gmail.com")
////   ).toDF("id","name","email")
////
////
////    val newdata=List(
////      (1,"karthik","karthik.new@gmail.com"),
////      (2,"veeer","veer@gmail.com"),
////      (4,"newuser","newuser@gmail.com")
////
////    ).toDF("id","name","email")
////
////
////
////    val updatedRecords=olddata.alias("o")
////      .join(newdata.alias("new"),olddata("id")===newdata("id"),"inner")
////      .filter(col("o.email")=!=col("new.email"))
////      .select(col("new.id"),col("new.name"),col("new.email"),col("o.email").as("prev_email"))
////
////
////
////
////    val unchangedRecords=olddata.join(updatedRecords,olddata("id")===updatedRecords("id"),"leftanti").withColumn("prev_email",lit("null"))
////
////
////    val newlyarrivedrecords=newdata.alias("new")
////        .join(olddata.alias("o"),newdata("id")===olddata("id"),"leftanti").withColumn("prev_email",lit("null"))
////
////
////
////    val df8=updatedRecords.union(unchangedRecords).union(newlyarrivedrecords)
//////  val df9=df8.coalesce(3)
//////
//////     print("number of partions --------",df9.rdd.getNumPartitions)
////
////
////    df8.createOrReplaceTempView("meera")
//
//
////
////    val df=spark.read
////      .format("csv")
////      .option("header",true)
////      .option("path","C:/Users/Karthik Kondpak/Documents/orders.csv")
////      .load()
////
////
////    val df3=df.persist(StorageLevel.DISK_ONLY_2)
//
//// df.write
////   .format("parquet")
////   .option("header",true)
////   .partitionBy("city")
////   .option("path","C:/Users/Karthik Kondpak/Documents/aug180")
////   .save()
//
//
////    val df2=spark.read
////      .format("parquet")
////      .option("header",true)
////      .option("path","C:/Users/Karthik Kondpak/Documents/aug180/city=chen/part-00000-2e5b1ac9-1f52-404c-ab82-8f795394c963.c000.snappy.parquet")
////      .load()
////
//// df2.show()
////
////scala.io.StdIn.readDouble()
//
//
//
////    val df2=spark.read
////      .format("parquet")
////      .option("header",true)
////      .option("path","C:/Users/Karthik Kondpak/Documents/aug180/city=chen/part-00000-2e5b1ac9-1f52-404c-ab82-8f795394c963.c000.snappy.parquet")
////      .load()
////
////
////
////    df2.select(col("salary"),when ------salary)
//
//////1)Updated Records
////
////    val updatedRecords=olddata.alias("o")
////      .join(newdata.alias("new"),olddata("id")===newdata("id"),"inner")
////      .filter(col("o.email")=!=col("new.email"))
////      .select(col("new.id"),col("new.name"),col("new.email"))
////
////
////
////
////    val newversioneddata=updatedRecords.withColumn("flag",lit(1))
////      .withColumn("start_date",current_date())
////      .withColumn("enddate",lit(Date.valueOf("9999-12-31")))
////
////
////
////
////    //2.expired records
////
////    val expiredRecords=olddata.alias("o")
////      .join(newdata.alias("new"),olddata("id")===newdata("id"),"inner")
////      .filter(col("o.email")=!=col("new.email"))
////      .select(col("o.id"),col("o.name"),col("o.email"))
////
////
////    //3 expired records we need to make expired flag,date
////
////    val expirednewverison=expiredRecords.withColumn("flag",lit(0))
////      .withColumn("start_date",current_date())
////      .withColumn("enddate",current_date())
////
////    //
//////  2  newly arrived records
////
////    val newlyarrivedrecords=newdata.alias("new")
////      .join(olddata.alias("o"),newdata("id")===olddata("id"),"leftanti").withColumn("flag",lit(1))
////      .withColumn("start_date",current_date())
////      .withColumn("enddate",lit(Date.valueOf("9999-12-31")))
////
////
////////unchnaged records=
//////    =============
////
////    val unchangedRecords=olddata.join(updatedRecords,olddata("id")===updatedRecords("id"),"leftanti").withColumn("flag",lit(1))
////      .withColumn("start_date",current_date())
////      .withColumn("enddate",lit(Date.valueOf("9999-12-31")))
////
////
//////    val result=newversioneddata.union(expirednewverison).union(newlyarrivedrecords).union(unchangedRecords).show()
//
//
//
//
//
//
//
//
////
////
////
////    //3 newly arrived records
////
////
////    val  nv=newdata.join(olddata,newdata("id")===olddata("id"),"leftanti")
//
//
//    //final result
//
////    val  res=updatedRecords.union(unchangedRecords).union(nv)
//
//
////    val olist=List("Delivered","Cancelled","Pending").toDF("status_list")
////
////
////     val df1=spark.read
////       .format("csv")
////       .option("header",true)
////       .option("path","C:/Users/Karthik Kondpak/Desktop/Dataset/employee_data_5000.csv")
////       .load()
////
////        df1.show(50000)
////
////
////
////
////
////   val data=List(("2025-08-10","2025-08-11"),("2025-08-12","2025-08-13")).toDF("ordered","delivered")
////
////    data.select(col("ordered") <= col("delivered")).show()
//
//
//
////
////
////
////
////
////
////
////
////    val condition=df1("country")===clist("country_list")
////
////    val join_type="inner"
////
////    val result=df1.join(clist,condition,join_type).drop(clist("country_list"))
////      .filter( col("customer_id").isNotNull)
////      .filter(
////        functions.length(
////          regexp_extract(col("phno"),"([0-9]+)",0))===10
////      )
////    .filter(
////      regexp_extract(
////        col("email"),"@([A-Za-z.]+)",1)=== "gmail.com"
////    )
////
////
////    result.show()
////
//////    val df2=df1.withColumn("stringtodate",to_date(col("join_date"),"dd-MM-yyyy") )
////
//// df1.withColumn("formatted_Date",date_format(to_date(col("join_date"),"dd-MM-yyyy"),"yyyy-MM-dd")
////
//// ).select(
////
//// col("email"),col("customer_id"),col("formatted_date")
////
////).distinct().show()
////
////
////
//
////
////      df2.show()
//
//
////        df1.select(    ).show()
//
//
////       &&
////
//
////
////
//
//
////    val data = List(
////      (1, "KitKat", 1000.0, "2021-01-01"),
////      (1, "KitKat", 2000.0, "2021-01-02"),
////      (1, "KitKat", 1000.0, "2021-01-03"),
////      (1, "KitKat", 2000.0, "2021-01-04"),
////      (1, "KitKat", 3000.0, "2021-01-05"),
////      (1, "KitKat", 1000.0, "2021-01-06")
////    )
////
////   val df=spark.createDataFrame(data).toDF("IT_ID", "IT_Name", "Price", "PriceDate")
////
////  val window=Window.orderBy(col("priceDate"))
////
////    val df1=df.select(
////      col("*"),
////      (col("price")-lag(col("price"),1)
////        .over(window)).as("diff")
////    ).show()
////
//
//
//
//
////
////
////              import spark.implicits._
////
////
////    val data=List((1,"karthik",10000),(2,"mohan",20000),(3,"vinay",1500),(4,"deva",3000)).toDF("id","name","salary")
////
////
////    val window=Window.orderBy(col("id")).rowsBetween(-2,0)
////
////    val res=data.select(col("*"),
////      functions.sum(col("salary")).over(window)
////
////    ) .show()
////
////
//
//
////    val prev=data.withColumn("previous_sal",lag(col("salary"),1).over(window))
////               .select(col("*"),(col("salary")-col("previous_sal"))/col("previous_sal")*100)
////               .show()
//
//
////    val window=Window.partitionBy("Category").orderBy(col("Product"))
////
////    val df=salesData.select(col("Product"), col("Category"), col("Revenue"),lag("Revenue",1).over(window).as("sttaus")).show()
//
////
////
////    val data = Seq(
////      ("Karthik", "Sales", 2023, 1200),
////      ("Ajay", "Marketing", 2022, 2000),
////      ("Vijay", "Sales", 2023, 1500),
////      ("Mohan", "Marketing", 2022, 1500),
////      ("Veer", "Sales", 2021, 2500),
////      ("Ajay", "Finance", 2023, 1800),
////      ("Kiran", "Sales", 2023, 1200),
////      ("Priya", "Finance", 2023, 2200),
////      ("Karthik", "Sales", 2022, 1300),
////      ("Ajay", "Marketing", 2023, 2100),
////      ("Vijay", "Finance", 2022, 2100),
////      ("Kiran", "Marketing", 2023, 2400),
////      ("Mohan", "Sales", 2022, 1000)
////    ).toDF("name","department","date","salary")
////
////
////
////    val window=Window.partitionBy("department","date").orderBy(desc("salary"))
////
////
////    val df=data.select(col("*"),rank().over(window).as("status")).show()
//
//
//
//
//
//
//
//
//
//
//    //    val df1=salesData.select(col("Product"),col("Category"),col("Revenue"),
////      functions.sum(col("Revenue")).over(window).alias("total_revenune"))
////
////    val df2=df1.select(col("Category"),col("total_revenune"),
////      row_number()
////        .over(
////         Window.
////           partitionBy(
////           col("Category")
////           )
////           .orderBy(
////             col("total_revenune")
////           )
////        ).as("status")
////    ).filter(col("status")===1).drop("status").show()
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
////    import org.apache.spark.sql.functions._
////    val df = List(("2023-10-07", "2023-10-10")).toDF("date1", "date2")
////    val dateDiffDf = df.withColumn("days_diff", add_months($"date2", 4)).show()
//
//
////    import org.apache.spark.sql.functions._
////    val df = Seq(("2023-10-07", null), (null, "2023-10-08")).toDF("date1", "date2")
////
////
////    df.show()
////
////    val filledDf = df.withColumn("date1", coalesce($"date1", lit("2023-01-01")))
////      .withColumn("date2", when($"date2".isNull, lit("2023-12-31")).otherwise($"date2")).show()
//
//
//
////    val df = Seq(("2023-10-07", "15:30:00")).toDF("date", "time")
////
////
////    val formattedDf = df.withColumn("formatted_date", date_format($"date", "yyyy.MM.dd")).show()
//
//
////
////    val df = Seq(("2023-10-07 15:30:00")).toDF("timestamp")
////    val extractedDf = df.withColumn("year", year($"timestamp"))
////      .withColumn("month", month($"timestamp"))
////      .withColumn("day", dayofmonth($"timestamp"))
////      .withColumn("current_Date",current_date())
////
////      extractedDf.show()
//
//
//
//
//
////    val salesData = Seq(
////      ("Product1", "Category1", 100),
////      ("Product2", "Category2", 200),
////      ("Product3", "Category1", 150),
////      ("Product4", "Category3", 300),
////      ("Product5", "Category2", 250),
////      ("Product6", "Category3", 180)
////    ).toDF("Product", "Category", "Revenue")
////
////
////    val window=Window.partitionBy(col("Category")).orderBy(col("Product"))
////
////    val res=salesData.select(col("Product"), col("Category"), col("Revenue"),functions.sum("Revenue").over(window)).show()
////
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
////
////    import spark.implicits._
////
////
//////    val sales = List(
//////      ("karthik", 60000),
//////      ("neha", 48000),
//////      ("priya", 30000),
//////      ("mohan", 24000),
//////      ("ajay", 52000),
//////      ("vijay", 45000),
//////      ("veer", 70000),
//////      ("aatish", 23000),
//////      ("animesh", 15000),
//////      ("nishad", 8000),
//////      ("varun", 29000),
//////      ("aadil", 32000)
//////
//////
//////    ).toDF("name", "total_sales")
//////
//////
//////    val df=sales.select(
//////      initcap(col("name")).as("name"),col("total_sales"),
//////      when(col("total_sales")>50000,lit("EXCELLENT"))
//////        . when(col("total_sales")>25000 && col("total_Sales")<=50000 ,lit("Good"))
//////        .otherwise("Needs Improvement").as("status")
//////
//////      ).groupBy("status").agg(functions.sum(col("total_sales"))).show()
////
////
////
////
////
//////    val df = Seq(("Hello", "World")).toDF("col1", "col2")
//////
//////    df.select(concat(col("col1"), lit(" "), col("col2")).as("greeting"))
//////
//////    df.select(functions.length(col("col1")).as("length")).show()
//////
//////    df.select(upper(col("col1")).as("upper"), lower(col("col1")).as("lower")).show()
////
//////    val df = Seq(("  Hello  ")).toDF("col1")
//////    df.select(functions.length(col("col1")).as("length")).show()
//////   df.select(functions.length(trim(col("col1"))).as("trimmed"), functions.length(ltrim(col("col1"))).as("left_trimmed"), functions.length(rtrim(col("col1"))).as("right_trimmed")).show()
//////
//////    df.select(substring(col("col1"), 2, 3).as("substr")).show()
////
//////    val df = Seq(("abc.def.ghi")).toDF("col1")
//////    df.select(substring_index(col("col1"), ".", 3).as("sub_index")).show()
////
////
////
//////    val df = Seq(("karthik kondpak")).toDF("col1")
//////    df.select(split(col("col1"), " ")(0).as("firstname"),
//////      split(col("col1"), " ")(1).as("last_name")).show(false)
////
////
//////    val df = Seq(("123abc")).toDF("col1")
//////
//////    df.select(regexp_replace(col("col1"), "[0-9]", "*").as("replaced")).show()
////
////
//////    val df = Seq(("Hello World")).toDF("col1")
//////    df.select(instr(col("col1"), "World").as("pos")).show()
//////
//////
//////
//////    df.selectExpr("replace(col1, 'World', 'Spark') as replaced").show()
////
////
////
////
////
//////
//////    df.select(lpad(col("col1"), 15, "*").as("lpad"), rpad(col("col1"), 15, "*").as("rpad")).show()
//////
//////    df.select(functions.reverse(col("col1")).as("reversed")).show()
////
////
//////    val df = Seq(("John", 30)).toDF("name", "age")
//////    df.select(format_string("Name: %s, Age: %d", col("name"), col("age")).as("formatted")).show()
////
//////
//////      val df = Seq(("Hello World")).toDF("col1")
//////    val df2=df.select(base64(col("col1")).as("base64"))
////
//////     df2.select(unbase64(col("base64")).cast("String")).show()
////
////
////
//////    val df = Seq((10, 3)).toDF("a", "b")
//////    df.select(
//////      (col("a") + col("b")).as("add"),
//////      (col("a") - col("b")).as("subtract"),
//////      (col("a") * col("b")).as("multiply"),
//////      (col("a") / col("b")).as("divide"),
//////      (col("a") % col("b")).as("modulus")
//////    ).show()
////
//////    val df = Seq((-10)).toDF("a")
//////    df.select(abs(col("a")).as("abs")).show()
////
////
//////    return an nearest integer >=number ---3
////
//////    val df = Seq((2.3)).toDF("a")
//////    df.select(ceil(col("a")).as("ceil")).show()
//////
//////    //return an nearest integer <=number
//////    df.select(floor(col("a")).as("floor")).show()
////
////
//////    val df = Seq((2.346)).toDF("a")
//////    df.select(round(col("a"), 2).as("round")).show()
////
////
////
////
//////    val df = Seq((2, 3)).toDF("a", "b")
//////    df.select(pow(col("a"), col("b")).as("power")).show()
////
////
////
////
////
////
////
////
////
////
////
////
////
////    //    val df=spark.read
//////      .format("json")
//////      .option("multiline",true)
//////      .option("path","C:/Users/Karthik Kondpak/Desktop/info.json")
//////      .load()
//////
//////
//////    df.select(col("id"),col("name"),col("city"),col("address.bio").as("bio"),col("address.info").as("info")
//////
//////
//////
//////      ,col("address.information.add").as("streer"),col("address.information.greet").as("greet")
//////
//////
//////    ).show()
////
////
////
//////    df.write
//////      .format("avro")
//////      .option("header",true)
//////      .mode(SaveMode.Overwrite)
//////      .option("path","C:/Users/Karthik Kondpak/Documents/aug2")
//////      .save()
//////
//////
//////
//////
//////    val df1=spark.read
//////      .format("orc")
//////      .option("header",true)
//////      .option("path","C:/Users/Karthik Kondpak/Documents/aug2/part-00000-fac3f945-f840-403e-a8b1-dff180a72cf2-c000.snappy.orc")
//////      .load()
////
////
////
//////
//////    df.
//////      part-00000-cda33c7b-9c92-4870-b720-d79211d46188-c000.snappy
////
////    import spark.implicits._
//
//
////    val df = List("2024-04-20").toDF("data")
////    df.select(regexp_extract(col("data"), "^([0-9]+)", 1).as("year"),
////      regexp_extract(col("data"), "-([0-9]+)", 1).as("month"),
////      regexp_extract(col("data"), "([0-9]+)$", 1).as("day")
////
////    ).show()
//
//
////    val data=List(("U001","john.doe@gmail.com","2024-01-01","2024-03-01"),
////    ("U002","jane.smith@outlook.com","2024-02-15","2024-03-10"),
////    ("U003","alice.jones@yahoo.org","2024-03-01","2024-03-20")).toDF("id","email","login_date","logout_date")
//
//
////    val df=data.withColumn("email_domain",regexp_extract(col("email"),r"@([A-Za-z.]+)",1))
//////     df.show()
////
////
////     val df2=df.select(upper(col("email_domain")).as("email_domain"))
//////
//////      df2.show()
////////    val df2=df.select(upper(col("email_domain"))
//////
//////
//////
////    val df3=df2.filter(col("email_domain").endsWith("ORG"))
////    df3.show()
//////
////// val df4=df.dropDuplicates(col("id"))
//////
////   df.groupBy("email_domain").agg(count(col("id"))).show()
//
//
//
////    val df=data.withColumn(""email_domain",regex_extract(col("email"),r"@([A-Za-z.]+)",1))
////      .select(upper(col("email_domain"))
////        .dropDuplicates(col("id"))
////        .groupBy("email_domain").agg(count(col("id")))
////
////
////    val df2=df.filter(col("email_domain").endsWith(".ORG"))
//
//
//
//
////data.createOrReplaceTempView("info")
////
////
////    spark.sql(
////      """
////
////         select id,email,count(id),
////         REGEXP_EXTRACT(email,"@([A-Za-z.]+)",1) as email_domain
////         from info group by id,email,email_domain
////
////        """
////    ).show()
//
//
//
//
//
//
//
//
//
//
//
//
////
////
////
////     try{
////      val ddlschema = "id Int,name String,salary Int,city String"
////
////
////      val pgschema = StructType(List(
////
////        StructField("id", IntegerType, nullable = true),
////        StructField("name", StringType, nullable = true),
////        StructField("salary", IntegerType, nullable = true),
////        StructField("city", StringType, nullable = true)
////
////      ))
////
////
////
////       def ReadingData():DataFrame={
////         spark.read
////           .format("csv")
////           .option("header", true)
////           .option("path", "C:/Users/Karthik Kondpak/Documents/orders.csv")
////           .load()
////
////       }
////
////
////       val df3=ReadingData()
////
////        df3.createOrReplaceTempView("karthik")
////
////       spark.sql(
////         """
////
////           select * from karthik
////
////
////        """
////       ).show()
//
//
////
////       def statusfunc(df:DataFrame):DataFrame={
////
////         df.select(
////
////           col("id"),
////           col("name"),
////           col("salary"),
////           col("city"),
////           when(col("salary") > 800, lit("Rich"))
////             .when(col("salary") > 500 && col("Salary") <= 800, lit("medium"))
////             .otherwise(lit("poor"))
////             .alias("status")
////         )
////
////
////       }
////
////
////       val df2=statusfunc(df3)
////       df2.show()
//
////    }
////    catch{
////
////      case e:java.io.FileNotFoundException=>
////        println("file not found exception")
////
////      case e:Exception=>
////        println("error message",e.getMessage)
////
////    }
////  finally{
////
////    spark.stop()
////  }
//
//    //    df.select(col("id"),col("name"),col("salary"),col("city"),when(col("salary")>500,lit("Rich")).otherwise(lit("Poor")).alias("status")).show()
//
//
////    df.write
////      .format("csv")
////      .mode(SaveMode.Overwrite)
////      .option("compression","gzip")
////      .option("path","C:/Users/Karthik Kondpak/Documents/july36677877")
////      .save()
//
//
//
//
////    var list1=List("Apple","Banana","orange")
////
////    var sc=new SparkContext("local[*]","spark-program")
////    var input1=sc.parallelize(list1)
////
//////
//////    # list2=[(1,"red"),(2,"yellow"),(3,"green")]
//////    #
//////    #
//////    # input2=sc.parallelize(list2)
//////    #
//////    # result=input1.join(input2)
////
////
////    var searchelement="an"
////
////    var result=input1.filter(x=>x.contains(searchelement))
////
////       result.collect.foreach(println)
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//    //    var num=30;
////    var count=0;
////    for(i<-1 to num){
////
////      if(num%i==0){
////
////        count=count+1
////      }
////
////
////    }
////
////    if(count==2){
////
////      print("given numbe ris prime number")
////
////    }
////    else{
////
////      print("given numbe is not prime number")
////
////    }
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
////    val sc=new SparkContext("local[4]","spark-program")
////
////    val rdd1=sc.textFile("C:/Users/Karthik Kondpak/Desktop/information.txt")
////
////    val rdd2=rdd1.flatMap(x=>x.split(" "))
////
////    val rdd3=rdd2.map(x=>(x,1))
////    val rdd4=rdd3.reduceByKey((x,y)=>x+y)
////
////    val rdd5=rdd4.sortBy(x=>x._2,false)
//// rdd5.take(1).foreach(println)
//////    val rdd6=rdd4.count()
//////    print(rdd6)
////
////   scala.io.StdIn.readLine()
//
//
////
////
////   val conf=new SparkConf()
////    conf.set("spark.app.name","spark-program")
////    conf.set("spark.master","local[4]")
////    //    conf.set("spark.serializer","org.apache.spark.serializer.KryoSerializer")
////    //    conf.set("spark.kryo.registrator","mykyroserialize")
////    //    conf.set("spark.kryoserializer.buffer","1024k")
////
////
////
////    val spark=SparkSession.builder()
////      .config(conf)
////      .getOrCreate()
////
////
////    import spark.implicits._
////
////    val df = List(("https://example.com/home"),("http://example.org/contact"),("https://example.com/jobs")).toDF("pd")
////
//////       val df2=df.withColumn("firstcolumn",split(col("pd"),"-")(0))
//////    .withColumn("secondcolumn",split(col("pd"),"-")(1))
//////    .withColumn("thirdcolumn",split(col("pd"),"-")(2)).show()
////   df.select(regexp_extract(col("pd"), "\\:([//A-Za-z./]+)", 1).alias("domain")).show(false)
////
////
//
//
//    //    rdd4.collect().foreach(println)
////
////
////
////
////
////   scala.io.StdIn.readInt()
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
////    import spark.implicits._
////
////
////    val df = Seq("xxxx-xxxx-xxxx-xxxx-1234").toDF("col")
////    df.select(regexp_extract($"col", "-([0-9]{4})", 1).as("last4")).show()
//
//
//
//
//
//
//
//
//    //    var input=str.split(" ")
////
////
////    for(i<-input.length-1 to 0 by -1){
////
////      var str=input(i)
////
////      for(j<- str.length-1 to 0 by -1){
////
////
////        print(str(j))
////
////      }
////      print(" ")
////
////    }
//
//
//
//  }
//
//}
//
//
//
//
//
////
////object first {
////
////  var a=10
////  def main(args: Array[String]): Unit = {
////
////
////
////    val spark=SparkSession.builder()
////      .appName("spark-program")
////      .master("local[4]")
////      .getOrCreate()
////
//////    val ddlschema=" id Int,name String,salary Int,city String"
////
////
////
////    val pgschema=StructType(List(
////
////      StructField("id",IntegerType),
////        StructField("name",StringType),
////        StructField("salary",IntegerType),
////        StructField("city",StringType)
////
////    ))
////
////
////
////
////
////
////
////
////    val df=spark.read
////      .format("csv")
////      .option("header",true)
////      .schema(pgschema)
////      .option("mode","DROPMALFORMED")
////      .option("path","C:/Users/Karthik Kondpak/Documents/details.csv")
////      .load()
////
////
////
//////    df.select(col("id"),column("name"),col("salary"),col("city"))
////
////
////
//////    df.select(col("id"),col("name"),col("salary"),col("city")
//////      ,when(col("salary")>700,"rich").otherwise("poor").alias("status")).show()
////
////
////
////  df.createOrReplaceTempView("karthik")
////
////    spark.sql(
////      """
////        select id,name,salary,city,
////
////        case
////        when salary>700 then "rich"
////        else "poor"
////
////        end  as status
////        from
////        karthik
////
////        """
////
////
////
////
////
////    ).show()
////
////
////
////
////
////
////
////
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
////    implicit def inttostring(x:Int):String={
////
////
////      x.toString
////    }
////
////
////   var str:String=40
//
//
//
//
//
////def info(arr:Array[Int]):Unit={
////
////for(i<-0 until arr.length){
////  println(arr(i))
////}
////  arr(1)=100
////print("after -----------")
////  for(i<-0 until arr.length){
////    println(arr(i))
////  }
////
////}
////
////
////info(Array(10,20,30,40,50,60,70))
//
//
//
//
////
////    def sum(a:Int,b:Int)={
////
////      var c=a+b
////
////      c
////
////    }
////
////    print(c)
////
////    var a=sum(10,20)
////
////    print(a)
//
//
//
//
////var list=List(10,20,30,40,50,60,7,9,1,3,5,7)
////
////
////print(list.filter(x=>x%2==0))
//
////def filterevennumbers(list:List[Int]):Unit={
////
////
////  for(i<-0 until list.length){
////
////    if(list(i)%2==0){
////      print(list(i))
////    }
////  }
////
////}
//
//
//
////    val conf=new SparkConf()
////    conf.set("spark.app.name","spark-program")
////    conf.set("spark.master","local[*]")
////
////
////
////    val spark=SparkSession.builder()
////      .config(conf)
////      .getOrCreate()
////
////
////
////    import spark.implicits._
//
//
////    val userList = List(
////      ("U001", "john.doe@gmail.com", "2024-01-01", "2024-03-01"),
////      ("U002", "jane.smith@outlook.com", "2024-02-15", "2024-03-10"),
////      ("U003", "alice.jones@yahoo.org", "2024-03-01", "2024-03-20"),
////      ("U004", "john@gmail.com", "2024-01-01", "2024-03-01"),
////      ("U005", "smith@outlook.com", "2024-02-15", "2024-03-10"),
////      ("U006", "jones@yahoo.org", "2024-03-01", "2024-03-20")
////    ).toDF("userid","email","signindate","signoutdate")
////
////
////   val df2=userList.select(col("userid"),col("email"),
////     regexp_extract(col("email"),"@([a-zA-z0-9]+)",1).as("domain_names"))
////     .dropDuplicates("userid")
////     .groupBy("domain_names").agg(count("userid"))
////
////
////   val df3=df2.filter(col("email").endsWith(".org")).show()
//
//
////    val customers = List(
////      ("C001", "+1-415-5551234", "2024-01-10", "WEST"),
////      ("C002", "+44-20-79461234", "2024-02-20", "EAST"),
////      ("C003", "+91-22-23451234", "2024-03-15", "NORTH")
////    ).toDF("cid","phno","signindate","location")
////
////  customers.select(regexp_extract(col("phno"),"\\-([0-9]+)$",1)).show()
//
////    val df2=customers.select(col("cid"),col("location"),split(col("phno"),"-")(0).as("countrycode"),
////      split(col("phno"),"-")(1).as("areacode"),
////      split(col("phno"),"-")(2).as("phonenumber")).dropDuplicates("phno")
////
////    val df4=df2.filter(!(col("countrycode")==="+1")).show()
////
////       df2.groupBy(col("location")).agg(count(col("cid")),max(col(""))).show()
//
//
//
////    val df3=df2.select(lower(col("location"))).show()
//
////
////    val df = Seq(("Hello", "World")).toDF("col1", "col2")
////    df.select(concat(col("col1"), lit(" "), col("col2")).as("greeting")).show()
////
////
////    df.select(concat_ws(" ", col("col1"), col("col2")).as("greeting")).show()
////
////
////    df.select(length(col("col1")).as("length")).show()
////
////
////    df.select(upper(col("col1")).as("upper"), lower(col("col1")).as("lower")).show()
////
////
////
//////    df.select(substring(col("col1"), 2, 3).as("substr")).show()
//////
//////
//////    val df1 = Seq(("abc.def.ghi.jkl.mnl.mpo")).toDF("col1")
//////    df1.select(substring_index(col("col1"), ".", 3).as("sub_index")).show()  // Up to the second dot
////
////
////
////    val df2 = Seq(("KARTHIK KONDPAK")).toDF("col1")
////   val df3= df2.select(split(col("col1"), " ").as("col_split"))
////
////     df3.select(col("col_split")(0).as("first_word"),col("col_split")(1).as("second_word")).show()
////
////
////    df3.select(col("col_split").getItem(0).as("first_word"),col("col_split").getItem(1).as("second_word")).show()
////
////
////
////    val df5 = Seq(("123abc")).toDF("col1")
////
////    df5.select(regexp_replace(col("col1"), "[0-9]", "X").as("replaced")).show()
////
////
////
////    val df7 = Seq(("Hello")).toDF("col1")
////    df7.select(instr(col("col1"), "World").as("pos")).show()
////
//////
//////    df.select(replace(col("col1"), 'World', 'Spark') ).show()
////    //
////
//////
//////    val df9 = Seq(("123-456-7890")).toDF("col1")
//////    df9.select(translate(col("col1"), "1234567890", "ABCDEFGHIJ").as("translated")).show()
////
////
////
////    df7.select(lpad(col("col1"), 15, "*").as("lpad"), rpad(col("col1"), 15, "*").as("rpad")).show()
////
////
////    df7.select(reverse(col("col1")).as("reversed")).show()
////
////
////
////    val df10= Seq(("John", 30)).toDF("name", "age")
////    df10.select(format_string("Name: %s, Age: %d", col("name"), col("age")).as("formatted")).show()
////
////
////
//////    val df11=df7.select(ascii( base64(col("col1")).as("base64"))
//////
//////    df11.select(unbase64(col("base64")).cast("string").as("decoded")).show()
////
////
////    val encodedDf = df7.select(base64(col("col1")).as("base64"))
////  encodedDf.select(unbase64(col("base64")).cast("string").as("decoded")).show()
//
//
////    val df = Seq("john.doe@gmail.com").toDF("col")
////    df.select(regexp_extract($"col", "@([a-zA-Z0-9.]+)", 1).as("domain")).show()
//
//
//
//
//
//
//
//    //
////    val spark=SparkSession.builder()
////      .appName("spark-program")
////      .master("local[*]")
////      .getOrCreate()
//
////    val scchema="id Int,name String,salary Int, city String"
//
////    val schema=StructType(List(
////      StructField("id",IntegerType),
////      StructField("name",StringType),
////      StructField("salary",IntegerType),
////      StructField("city",StringType)
////    ))
//
//
//
////    val orderData = List(
////      ("Order1", "John", 100),
////      ("Order2", "Alice", 200),
////      ("Order3", "Bob", 150),
////      ("Order4", "Alice", 300),
////      ("Order5", "Bob", 250),
////      ("Order6", "John", 400)
////    ).toDF("OrderID", "Customer", "Amount")
////
////
////    orderData.groupBy("Customer")
////      .agg(
////          count(col("OrderID")).as("countoforders")
////          ,sum(col("Amount")).as("Sumofamount")
////    ).show()
//
//
//
//////    val scoreData = Seq(
//////      ("Alice", "Math", 80),
//////      ("Bob", "Math", 90),
//////      ("Alice", "Science", 70),
//////      ("Bob", "Science", 85),
//////      ("Alice", "English", 75),
//////      ("Bob", "English", 95)
//////    ).toDF("Student", "Subject", "Score")
//////
//////
//////   scoreData.groupBy("Subject").agg(avg(col("Score"))).show()
//////
//////
//////
//////    scoreData.groupBy("Student").agg(max(col("Score"))).show()
////
////
////
////    val purchaseData = Seq(
////      ("Customer1", "Product1", 100),
////      ("Customer1", "Product2", 150),
////      ("Customer1", "Product3", 200),
////      ("Customer2", "Product2", 120),
////      ("Customer2", "Product3", 180),
////      ("Customer3", "Product1", 80),
////      ("Customer3", "Product3", 250)
////
////    ).toDF("Customer", "Product", "Amount")
////
////
////
////    purchaseData.groupBy("Customer").agg(countDistinct((col("Product"))),sum(col("Amount"))).show()
////
////
////
////
////
////
////
////
////
////
////
////
//////    orderData.groupBy("Customer").agg(count(col("order_id"),sum(col("Amount"))
////
////
////
//////    val  df=spark.read
//////      .format("csv")
//////      .option("header","true")
//////      .schema(schema)
//////      .option("path","C:/Users/Karthik Kondpak/Documents/details.csv")
//////      .load()
////
////
//////    val data=List((1,"manoj",56),(2,"vinay",78),(3,"mohan",67),(4,"veer",78))
//////
//////
//////    val df=spark.createDataFrame(data)
//////
//////    val df2=df.toDF("id","name","age")
//////
//////    df2.show()
////
////    import spark.implicits._
////
////
////    val data=List((1,"karthik Kondpak",56),(2,"Meera Kumar",78),(3,"mohan bhaskar",67),(4,"veer mohan",78)).toDF("id","name","age")
////
////
////    val df2=data.withColumn("Firstname",functions.split(col("name")," "))
////
////    val df3=df2.select(col("Firstname")(0).alias("f_name"),col("Firstname")(1).alias("l_name"))
////
////      df3.show()
////
////
////
//////    val df1=data.withColumn("pension",when(col("age")>55,"eligible").otherwise("noteligible"))
//////      .withColumn("details",when(col("id")>3,"senior").otherwise("junior"))
////
////
//////    val df2=df1.withColumnRenamed("id","person_id")
//////      .withColumnRenamed("name","fullname")
//////      .withColumnRenamed("age","person_age")
//////      .withColumnRenamed("pension","eligibility")
//////
//////    val df2=df1.toDF("PERSON_ID","FIRSTNAME","AGE_OF_PERSOM","ELIGIBILITY_CRITERIA","DETAILS")
//////
//////    df2.filter(col("FIRSTNAME").startsWith("m")).show()
//////
//////
//////    df2.filter(col("FIRSTNAME").endsWith("j")).show()
////
//////    df2.select(col("PERSON_ID"),initcap(col("FIRSTNAME")).alias("FIRST_NAME")).show()
////
//////    df2.filter(col("FIRSTNAME").startsWith('m'))
////
////
////
////    //    df.select(
//////
//////      col("id"),
//////      col("name"),
//////      col("salary"),
//////      col("city"),
//////
//////      when(col("salary")<=100,"POOR").
//////        when(col("salary")>100 && col("salary")<200,"medium")
//////        .otherwise("RICH").alias("category")
//////
//////    ).show()
////
////
////
////
//////    df.createOrReplaceTempView("karthik")
////
////
//////    spark.sql(
//////      """
//////         select
//////        id,name,salary,city,
//////        case
//////         when salary<100 then "poor"
//////         when salary>100 and salary<200 then "medium"
//////         else "rich"
//////
//////        end as category
//////
//////       from
//////       karthik
//////        """
//////
//////      ).show()
////
////
////
////
////    df.write
////      .option("header",true)
////      .mode(SaveMode.Overwrite)
////      .option("path","C:/Users/Karthik Kondpak/Documents/march28")
////      .save()
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
//
////
////scala.io.StdIn.readLine()
//
////
////  }
////
////}
//
//
//
//
//
