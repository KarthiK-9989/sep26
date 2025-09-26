////import org.apache.spark.SparkConf
////import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession, functions}
////import org.apache.spark.sql.catalyst.expressions.{Month, Year}
////import org.apache.spark.sql.expressions.Window
////import org.apache.spark.sql.functions.{abs ,add_months, asc, avg, base64, broadcast, ceil, coalesce, col, concat, concat_ws, count, current_date, date_add, date_format, date_sub, datediff, dayofmonth, dayofweek, dense_rank, desc, floor, format_string, initcap, instr, lag, lead, length, lit, lower, lpad, ltrim, max, min, month, months_between, pow, rand, randn, rank, regexp_extract, regexp_replace, reverse, round, row_number, rpad, rtrim, split, substring, substring_index, sum, to_date, to_timestamp, translate, trim, unbase64, upper, when, year}
////import org.apache.spark.storage.StorageLevel
//
//
//
//object karthik {
//
//  def main(args: Array[String]): Unit = {
//
//
//        val conf=new SparkConf()
//        conf.set("spark.app.name","spark-program")
//        conf.set("spark.master","local[4]")
//    //    conf.set("spark.serializer","org.apache.spark.serializer.KryoSerializer")
//    //    conf.set("spark.kryo.registrator","mykyroserialize")
//    //    conf.set("spark.kryoserializer.buffer","1024k")
//
//
//
//        val spark=SparkSession.builder()
//          .config(conf)
//          .getOrCreate()
//
//        import spark.implicits._
//
//
//
//    val olddata = Seq(
//      (1, "Karthik", "karthik.old@gmail.com"),
//      (2, "Veer", "veer@gmail.com"),
//      (3, "Veena", "veena@gmail.com")
//    ).toDF("id", "name", "email")
//
//
//
//
//
//    val newData = Seq(
//      (1, "Karthik", "karthik.new1@gmail.com"),
//      (2, "Veer", "veer@gmail.com"),
//      (4, "NewUser", "newuser@gmail.com")
//    ).toDF("id", "name", "email")
//
//
//
//
//
//
////
////    1: get the updated records:
////    =============================
//
//
//    val updatedRecord=olddata.alias("o")
//      .join(newData.alias("new"),olddata("id")===newData("id"),"inner")
//      .filter(col("o.email")=!=col("new.email"))
//      .select(col("new.id"),col("new.name"),col("new.email"),col("new.start_date"),col("new.enddate"))
//
//
//
//// 2nd step : get unchanged records:
////    ===========================
//
//   val unchanged_records= olddata.alias("o")
//      .join(updatedRecord.alias("up"),olddata("id")===updatedRecord("id"),"leftanti")
//     .withColumn("end_date",lit("9999-12-31"))
//     .withColumn("flag",lit(true))
//
//
//
////    3rd step:
////      ========
////
//val new_records= newData.alias("new")
//  .join(olddata.alias("o"),olddata("id")===newData("id"),"leftanti")
//  .withColumn("flag",lit(true))
//
//
////
////    4th expire oldrecords:
////      =================
//
//    val expireoldrecords=olddata.alias("o")
//      .join(newData.alias("new"),olddata("id")===newData("id"),"inner")
//      .filter(col("o.email")=!=col("new.email"))
//      .select(col("o.id"),col("o.name"),col("o.email"),col("o.startdate"))
//      .withColumn("end_date",current_date())
//      .withColumn("flag",lit(false))
////
////    5th update new records
//
//    val up=olddata.alias("o")
//      .join(newData.alias("new"),olddata("id")===newData("id"),"inner")
//      .filter(col("o.email")=!=col("new.email"))
//      .select(col("new.id"),col("new.name"),col("new.email"),col("new.start_date"),col("new.enddate"))
//      .withColumn("flag",lit(true))
//
//
//
//
//
////
//    val final_data=expireoldrecords.union(up).union(unchanged_records).union(new_records).show()
//
////    var num=6
////    var count=0
////
////    for(i<- 1 to 5 by 1){
////
////      if(num%i==0){
////
////        count=count+1
////      }
////    }
////
////    if(count==2){
////
////      print("its prime")
////
////    }
////    else{
////
////      print("its not prime")
////
////    }
//
////    var num=444
////    var og=num
////    var rem=0
////    var rev=0
////
////    while(num!=0){
////      rem=num%10
////      rev=rev*10+rem
////      num=num/10
////    }
////
////   if(rev==og){
////
////     print("palindrome ")
////   }
////    else{
////      print(" its not a palindrome ")
////    }
////
////    val arr=Array(10,20,30,40,50)
////
////
////    val len=arr.length;
////
////
////    for(i<-0 until len){
////
////      print(arr(i))
////    }
//
//
////    println("enter the array length")
////    val length=scala.io.StdIn.readInt()
////
////
////    val arr=new Array[Int](length)
////
////    print("enter the array elements")
////    for(i<-0 until length){
////      println("isnert the element at :"+i+"th index")
////
////      arr(i)=scala.io.StdIn.readInt()
////
////    }
////
////    for(i<-0 until length){
////      println(arr(i))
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
////
////   var k=0
////
////    for(i<-1 to 40){
////      var num=i
////      var count=0;
////
////      for(i<-1 to num){
////
////        if(num%i==0){
////          count=count+1
////        }
////
////      }
////
////      if(count==2){
////
////        k=k+1
////        if(k==10){
////          print(i)
////        }
////      }
////
////
////    }
//
////var arr=Array(10,20,30,40,50,60,70,80)
////    var target=100
////
////    for(i<-0 until arr.length)
////    {
////
////      for(j<-i+1 until arr.length){
////        if(arr(i)+arr(j)==target)
////        {
////          print(arr(i),arr(j))
////
////        }
////
////      }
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
//    //    var a:Int=10
////
////   var b:Int=30
//
//
////  var c=a>10
////    print(c)
////
////    print(a>10)
////
////
////    var d=b>25
////
////    print(d)
////
////    print(b>25)
//
//
////    var a=10
////    var b=20
////    var c=30
////
////    if(a>b && a>c){
////
////      print("a is bigger")
////    }
////    else if(b>a && b>c ){
////      print("b is bigger")
////    }
////  else{
////    print(" c is bigger")
////  }
//
//
////
////    for(i<-5 to 1 by -1) {
////
////      for(j<-i to 1 by -1){
////
////        print(j+ " ")
////
////
////      }
////      println(" ")
////
////
////    }
////    var num=2
////    for(i<-2 to 5 by 1) {
////
////      for(j<-2 to i by 1){
////
////        print(num + " ")
////       num=num+1
////
////      }
////      println(" ")
////
////
////    }
//
//
//
////    for(i<- 1 to 3){
////      print("hello world")
////    }
//
//
//
//
////    val conf=new SparkConf()
////    conf.set("spark.app.name","spark-program")
////    conf.set("spark.master","local[4]")
//////    conf.set("spark.serializer","org.apache.spark.serializer.KryoSerializer")
//////    conf.set("spark.kryo.registrator","mykyroserialize")
//////    conf.set("spark.kryoserializer.buffer","1024k")
////
////
////
////    val spark=SparkSession.builder()
////      .config(conf)
////      .getOrCreate()
////
////    import spark.implicits._
////
////
////            val df1=spark.read
////              .format("csv")
////              .option("header","true")
////              .option("path","C:/Users/Karthik Kondpak/Documents/details.csv")
////              .load()
////
////
////
////     val df2=df1.withColumnRenamed("city","newcity").cache()
////
////
////
////
////      val df3= df1.write
////         .format("csv")
////         .option("header","true")
////         .bucketBy(4,"id")
////         .mode(SaveMode.Overwrite)
////         .option("path","C:/Users/Karthik Kondpak/Documents/june21op")
////         .saveAsTable("info")
////
//
//
//
////    val df2=spark.read
////      .format("parquet")
////      .option("header","true")
////      .option("path","C:/Users/Karthik Kondpak/Documents/june21op/city=hyd/*")
////      .load()
//
//
////   df2.show()
//
//
//
//
//
//
////        val df2=spark.read
////          .format("csv")
////          .option("header","true")
////          .option("path","C:/Users/Karthik Kondpak/Documents/info.csv")
////          .load()
////
////
////
////        val df3=spark.read
////          .format("csv")
////          .option("header","true")
////          .option("path","C:/Users/Karthik Kondpak/Documents/meena.csv")
////          .load()
////
////        df2.show(30)
////
////
////        val condition1=df1("id")===df2("id")
////
////        val condition2=df3("id")===df1("id")
////
////        val  jointype1="inner"
////
////        val  jointype2="left"
////
////
////
////        val joineddf=df1.join(df2,condition1,jointype1)
////          .join(df3,condition2,jointype2).select()
////
////        val df4=joineddf.rdd
////
////        print("number of partitions------------",df4.getNumPartitions)
////
////
////
////
////    joineddf.show()
//
//
////        val window=Window.orderBy()
////
////        val df2=df.select(col("id"),col("name"),col("salary"),sum(col("salary")).over(window))
////         df2.show()
//
//
//
////       val df2=df1.rdd
////
////     print("number of partitions------------",df2.getNumPartitions)
////
////
////     val df3=df2.repartition(4)
////
////    print("number of partitions------------",df3.getNumPartitions)
////
////
////    val df4=df3.coalesce(2)
////
////    print("number of partitions------------",df4.getNumPartitions)
//
//
//
////
////
////
////    val customers = List(
////      (1, "karthik", Some("2023-01-15")),
////      (2, "Mohan", Some("2023-02-10")),
////      (3, "Vinay", None)
////    ).toDF("id","name","date")
////
////    val orders = List(
////      (1, "electronics", Some(300.50), "2023-01-20"),
////      (1, "clothing", None, "2023-01-25"),
////      (2, "groceries", Some(120.00), "2023-02-15"),
////      (3, "clothing", Some(50.00), "2023-02-20")
////    ).toDF("id","category","amount","date")
////
////
////
////    val condition=customers("id")===orders("id")
////
////    val jointype="inner"
////
////    val jd=customers.join(orders,condition,jointype)
////      .drop(orders("id")).groupBy("name").agg(sum("amount").alias("total_sales_amount"))
//////      .withColumn("status",when(col("total_sales_amount")>=300,"High")
//////        .when(col("total_sales_amount")>100 && col("total_sales_amount")<250,"medium")
//////        .otherwise("low")
//////      )
////
////
////
////    print("number of partitions------------",jd.rdd.getNumPartitions)
//
//
//
//
////    val sales = List(
////      (1, "East", Some(500), "2023-01-05"),
////      (2, "West", Some(1000), "2023-02-10"),
////      (3, "North", None, "2023-03-15"),
////      (4, "East", Some(200), "2023-04-01")
////    ).toDF("id","region","sales","date")
////
////    val regions = List(
////      ("East", "Region1"),
////      ("West", "Region2"),
////      ("North", "Region3"),
////      ("South", "Region4")
////    ).toDF("region","regionCatgeory")
////
////
////    val condition=sales("region")===regions("region")
////
////    val jointype="inner"
////
////    val jd=sales.join(regions,condition,jointype)
////      .drop(regions("region"))
////      .withColumn("rnk",
////        rank().over(
////            Window.orderBy(col("sales").desc)
////          )).select(col("id"),col("region"),coalesce(col("sales"),lit("NA")).as("sales"),col("date"),col("regionCatgeory"),col("rnk"),
////
////          when(
////                  col("sales")>=500,lit("top")
////             ).otherwise("low")
////           )
////       .groupBy("region").agg(sum(col("sales"))).show()
//
////      .select(col("id"),"region","sales","date","regionCatgeory","rnk",
////          when(
////            col("sales")>=500,lit("top")
////          ).otherwise("low")
////      ).coalesce(col("sales"),"NA")
////          .groupBy("region").agg(sum(col("sales")))
////
////
//
//
//
////    val loginsData = Seq(
////      (1, "Karthik", 101, "2024-06-01"),
////      (1, "Karthik", 101,"2024-06-05"),
////      (1, "Karthik", 101, "2024-06-15"),
////      (2, "Prathik", 101, "2024-05-25"),
////      (2, "Prathik", 101, "2024-06-10"),
////      (3, "Veer", 102, "2024-06-01"),
////      (3, "Veer", 102, "2024-06-02"),
////      (3, "Veer", 102, "2024-06-04"),
////      (4, "Veena", 103, "2024-05-20"),
////      (4, "Veena", 103, "2024-06-10")
////    ).toDF("emp_id", "emp_name", "dept_id", "date")
////
////    loginsData.groupBy("emp_id")
////      .agg(min(col("date")).as("first_login"),max(col("date")).as("last_login")).show()
//
//
////    val salariesData = List(
////    (1, "2023-01-01", 50000.0),
////    (1, "2023-06-01", 55000.0),
////    (1, "2024-01-01", 60000.0),
////    (2, "2023-01-01", 48000.0),
////    (2, "2024-01-01", 48000.0),
////    (3, "2023-03-01", 52000.0),
////    (3, "2024-01-01", 53000.0),
////    (4, "2023-02-01", 47000.0),
////    (4, "2023-08-01", 50000.0)
////   ).toDF("id","date","salary")
////
////
////    salariesData.groupBy("id")
////      .agg(
////        avg(
////          col("salary").alias("avg_salary"))
////          ,count(col("id").alias("count_of_Records")
////      )
////      ).show()
//
//    //
////
////    val condition=loginsData("emp_id")===salariesData("id")
////
////    val jointype="inner"
////
////    val jd=loginsData.join(salariesData,condition,jointype)
////      .drop(salariesData("id"))
////      .drop(salariesData("date"))
////      .withColumn("prevsalary",lag(col("salary"),1).over(Window.partitionBy(col("emp_id")).orderBy(col("date"))))
////      .withColumn("diff",col("salary")-col("prevsalary")).show()
////
//////    loginsData .groupBy("emp_id")
//////      .agg(
//////        max(col("date")).as("latest_login"))
//////      .withColumn("days_since_the",
//////        datediff(current_date(),col("latest_login"))
//////      ).show()
//////
//////
//////   val window=Window.partitionBy("emp_id").orderBy(col("date").desc)
//////
//////    val df2=
//////      loginsData.withColumn("rnk",rank().over(window)).
//////        filter(col("rnk")===1)
//////        .withColumn("days_since_the",datediff(current_date(),col("date"))).show()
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
//
//
//
//
//
//
//    //
//
////
//
//
//
//
//
////    val ratingData = Seq(
////      ("User1", "Movie1", 4.5),
////      ("User1", "Movie2", 3.5),
////      ("User1", "Movie3", 2.5),
////      ("User1", "Movie4", 4.0),
////      ("User1", "Movie5", 3.0),
////      ("User1", "Movie6", 4.5),
////      ("User2", "Movie1", 3.0),
////      ("User2", "Movie2", 4.0),
////      ("User2", "Movie3", 4.5),
////      ("User2", "Movie4", 3.5),
////      ("User2", "Movie5", 4.0),
////      ("User2", "Movie6", 3.5)
////    ).toDF("User", "Movie", "Rating")
////
////
////    val window=Window.partitionBy(col("User")).orderBy(col("Rating")).rowsBetween(0,2)
////
////    val df2=ratingData.select(col("User"),col("Movie"),col("Rating"),avg(col("Rating")).over(window))
////
////       df2.show()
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
//    //    def filterBySalary(df:DataFrame):DataFrame={
////
////      df.filter(col("salary")>400)
////
////    }
////
////    filterBySalary(df).show()
////
////
////    +-----+-------+------+----------+
////    |IT_ID|IT_Name| Price| PriceDate|
////    +-----+-------+------+----------+
////    |	1| KitKat|1000.0|2021-01-01|
////      |	1| KitKat|2000.0|2021-01-02|
////      |	1| KitKat|1000.0|2021-01-03|
////      |	1| KitKat|2000.0|2021-01-04|
////      |	1| KitKat|3000.0|2021-01-05|
////      |	1| KitKat|1000.0|2021-01-06|
////      +-----+-------+------+----------+
//
//
////     val df=List(
////
////       (1,"KITKAT",1000.0,"2021-01-01"),
////
////       (1,"KITKAT",2000.0,"2021-01-02"),
////
////         (1,"KITKAT",1000.0,"2021-01-03"),
////
////         (1,"KITKAT",2000.0,"2021-01-04"),
////
////         (1,"KITKAT",3000.0,"2021-01-05"),
////
////         (1,"KITKAT",1000.0,"2021-01-06")
////     ).toDF("IT_ID","IT_Name","Price", "PriceDate")
////
////    val window=Window.orderBy("PriceDate")
////
////    val df2=df.select(col("IT_Id"),col("IT_Name"),col("Price")
////      ,col("Price"),lag(col("Price"),1).over(window),
////      col("Price")-lag(col("Price"),1).over(window)).show()
//
//
//
//
//
////
////    df.write
////      .format("csv")
////      .option("header","true")
////      .option("path",output)
////      .save()
//
//
////    val data = List(
////      ("Karthik", "karthik@gmail.com", "2023-12-12", "Data Engineer", 85000),
////      ("Veer", "veer@yahoo.com", "2022-11-01", "Business Analyst", 65000),
////      ("Veena", "veena@company.org", "2021-06-15", "Data Scientist", 105000),
////      ("Vinay", "vinay@gmail.com", "2024-01-10", "Intern", 25000),
////      ("Vijay", "vijay@hotmail.com", "2020-05-22", "Senior Manager", 125000)
////    )
////
////    val df = data.toDF("name", "email", "join_date", "designation", "salary")
////
////
////
//////    df.select(col("name"), col("email"), col("join_date"), col("designation"), col("salary")).show()
////
////
////    df.select(min(col("salary")),max(col("salary")),count(col("salary"))).show()
////
////
////    df.groupBy("name").agg(min(col("salary")),max(col("salary")),count(col("salary"))).show()
//
//
////    val orderData = Seq(
////      ("Order1", "John", 100),
////      ("Order2", "Alice", 200),
////      ("Order3", "Bob", 150),
////      ("Order4", "Alice", 300),
////      ("Order5", "Bob", 250),
////      ("Order6", "John", 400)
////    ).toDF("OrderID", "Customer", "Amount")
////
//////    Finding the count of orders placed by each customer and the total order amount for
//////      each customer.
////
//////
//////    orderData.groupBy(col("Customer")).agg(count(col("OrderID")).alias("count")).show()
////
////
////
////
////    orderData.createOrReplaceTempView("info")
////
////    spark.sql(
////      """
////select Customer,count(OrderId)as count from info group by Customer
////
////
////
////"""
////    ).show()
//
//
////    val input = Seq(
////      ("Product1", "Category1", 100),
////      ("Product2", "Category2", 200),
////      ("Product3", "Category1", 150),
////      ("Product4", "Category3", 300),
////      ("Product5", "Category2", 250),
////
////      ("Product6", "Category3", 180)
////    ).toDF("Product", "Category", "Revenue")
////
////
////    val wd=Window.partitionBy(col("Category")).orderBy(col("Revenue"))
////
////    val df2=input.select(col("Product"),col("Category"),col("Revenue"),lag(col("Revenue"),1).over(wd))
////
////     df2.show()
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
//    //    val df2=df.select (
////
////
////      lower(split(col("email"),"@")(1)).as("email_domain"),
////      round(months_between(current_date,col("join_date"))/12).as("experience_years"),
////
////
////      when(col("salary")<50000,"Low").
////      when(col("salary")>50000 && col("salary")<10000,"Medium")
////      .otherwise("High").as("status_in_salary"),
////
////
////
////      when(col("email").endsWith("company.org"),"yes").otherwise("NO").as("is_internal"),
////
////      col("salary").as("current_salary")
////
////    )
////
////    val df3=df2.withColumn("experience_status",when(col("experience_years")<=1.0,"New").
////        when(col("experience_years")>=1.0 && col("experience_years")<=3.0,"Experienced")
////       .otherwise("veteran").as("experince_status")
////    ).show()
//
//
////
////    df.select(
////      when(
////        col("salary")>80000 &&
////          round(months_between(current_date,col("join_date"))/12,0)>2,"yes")
////        .otherwise("No").as("bonus_eligible"),
////
////        year(col("join_date")).as("Join_year"),
////        month(col("join_date")).as("join_month"),
////          upper(col("name")).as("name_upper"),
////          when( month(current_date)===month(col("join_date")),"yes").otherwise("No").as("ANNIVERSARY_MONTH"),
////          lower(trim(col("email"))),
////          col("designation").as("job_title")
////    ).show()
//
////
////    df.select(
////
////      when(col("designation").startsWith("Senior") || col("salary")>10000,"Leadership")
////        .when(col("designation").startsWith("Intern"),"Fresher")
////        .otherwise("staff").as("designation_status"),
////
//////        when(dayofweek(col("join_date"))===6 ||dayofweek(col("join_date"))===5|| dayofweek(col("join_date"))===4 ||
//////        dayofweek(col("join_date"))===3 || dayofweek(col("join_date"))===2,"weekday_joier")
//////          .otherwise("weekend_joiner").as("joined_status"),
////
////
////              when(dayofweek(col("join_date"))=!=1 ||dayofweek(col("join_date"))=!=7,"weekday_joier")
////                .otherwise("weekend_joiner").as("joined_status"),
////
////
//////      when(
//////        dayofweek(
//////            col("join_date")
//////        ).isin(2,3,4,5,6)
//////        ,"weekjoiner")
//////        .otherwise("weekend_joiner")
//////        .as("joined_status"),
////
////
////    round(col("salary")/10000,2).as("salary_lakhs"),
////
////    substring(col("name"),1,1).as("first_letter"),
////
////    when(col("email").contains("gmail"),"yes").otherwise("No").as("is_gmail_user"),
////
////    col("name").as("emp_name")
////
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
////    val df2=df1.select(
////      col("id"),
////      col("name"),
////      col("salary"),
////        when(col("salary")>5000,"rich").
////          otherwise("poor").alias("status")
////    )
////
////    df1.createOrReplaceTempView("karthik")
////
////    spark.sql(
////      """
////        select
////         id,
////         name,
////         salary,
////         case
////         when salary>5000 then "rich"
////         else "poor"
////        end as status
////        from  karthik
////        """
////
////     ).show()
//
//
//
//
//
//
////    employees.show()
//
////
////    val df = List(("Hello", "World")).toDF("col1", "col2")
//////    df.select(concat_ws(" ", col("col1"), col("col2")).as("greeting")).show()
////
////
////    df.select(upper(col("col1")).as("u"),lower(col("col1")).as("l1")).show()
//
//
//
////    val df = Seq(("abc.def.ghi")).toDF("col1")
////    df.select(substring_index(col("col1"), ".", 2).as("sub_index")).show()  // Up to the second dot
//
//
////    val df = Seq(("123abc")).toDF("col1")
////    df.select(regexp_replace(col("col1"), "[0-9]", "X").as("replaced")).show()
////
////
////
////
////    Returns the position of the first occurrence of a substring in a string.
////    val df = Seq(("Hello World")).toDF("col1")
////    df.select(instr(col("col1"), "World").as("pos")).show()
//
//
//
////    val df = Seq(("hello world")).toDF("col1")
//
////    df.select(initcap(col("col1")).as("initcap")).show()
//
//
//
////    df.select(lpad(col("col1"), 15, "*").as("lpad"), rpad(col("col1"), 15, "*").as("rpad")).show()
//
////    df.select(reverse(col("col1")).as("reversed")).show()
//
//
////    val df1=df.select( base64(col("col1")).as("base64"))
////
////    df1.select(unbase64(col("base64")).cast("string").as("decoded")).show()
//
//
//
////    val df = Seq((10, 3)).toDF("a", "b")
////    df.select(
////      (col("a") + col("b")).as("add"),
////      (col("a") - col("b")).as("subtract"),
////      (col("a") * col("b")).as("multiply"),
////      (col("a") / col("b")).as("divide"),
////      (col("a") % col("b")).as("modulus")
////    ).show()
//
//
////    val df = Seq((2.3)).toDF("a")
////    df.select(floor(col("a")).as("ceil")).show()
//
////    val df = Seq((2.345)).toDF("a")
////    df.select(round(col("a"), 2).as("round")).show()
////
////    import org.apache.spark.sql.functions._
////    val df = List(("2023-10-07", "15:30:00")).toDF("date_str", "time_str")
////
////      df.printSchema()
//
////
////    val formatdf=df.select(to_date(col("date_str")),to_timestamp(col("time_str")))
////
////           formatdf.show()
////           formatdf.printSchema()
//
//
//
//
//
//
//
//
////    val df = List(("2023-10-07", "2023-10-10")).toDF("date1", "date2")
////    val dateDiffDf = df.select(add_months(col("date2"),4 )).show()
//
//
//
//
////    val df = Seq(("2023-10-07", null), (null, "2023-10-08")).toDF("date1", "date2").show()
//
//
//
//
//
//
////    val formattedDf = df.withColumn("date", to_date($"date_str"))
////      .withColumn("time", to_timestamp($"time_str"))
////
//
//
//
////    val df = Seq(("2023-10-07", "15:30:00")).toDF("date", "time")
////    val formattedDf = df.withColumn("formatted_date", date_format($"date", "%m")).show()
//
//
//
//
////    val df = Seq(("2023-10-07 15:30:00")).toDF("timestamp")
////    val extractedDf = df.withColumn("year", year($"timestamp"))
////      .withColumn("month", month($"timestamp"))
////      .withColumn("day", dayofmonth($"timestamp")).show()
//
//
//
//
////        val df = List(
////          (1, "AJAY", 28),
////          (2, "VIJAY", 35),
////          (3, "MANOJ", 22)
////        ).toDF("id","name","age")
////
////
////      val df2=df.toDF("student_id","student_name","student_age").show()
//
////     val df2=df.withColumn("status",when(col("age")>55,lit("eligible")).otherwise("not-eligible")).show()
////
////
////     val df3=df.select(col("id"),when(col("age")>55,lit("eligible")).otherwise("not-eligible").as("status")).show()
//
//    //    val df = Seq(("  Hello  ")).toDF("col1")
////
////     val df2=df.select((trim(col("col1"))).as("length"))
////     df2.show()
////
////    df2.select(substring(col("length"), 2, 3).as("substr")).show()  // From position 2, length 3
//
//
//
//    //    val employees = List(
////      (1, "AJAY", 28),
////      (2, "VIJAY", 35),
////      (3, "MANOJ", 22)
////    )
////
////    val df=spark.createDataFrame(employees)
////
////    val inputdf=df.toDF("id","name","age")
//
////    inputdf.select(col("id"),col("name"),col("age"),
////
////      when(col("age")>=18,"adult").otherwise("young").as("is_adult")
////    ).show()
//
//
////    inputdf.createOrReplaceTempView("karthik")
////
////        spark.sql(
////          """
////            select
////             id,
////             name,
////             age,
////             case
////             when age>=18 then "adult"
////             else "young"
////            end as is_adult
////            from  karthik
////            """
////
////         ).show()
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
//    //    val df2=spark.read
////      .format("csv")
////      .option("header","true")
////      .option("path","C:/Users/Karthik Kondpak/Documents/info.csv")
////      .load()
////
////
////    val df3=spark.read
////      .format("csv")
////      .option("header","true")
////      .option("path","C:/Users/Karthik Kondpak/Documents/meena.csv")
////      .load()
//
//
//
////    val jointype1="inner"
////
////    val jointype2="left"
////
////    val condition=df1("id")===df2("id")
////
////    val condition1=df1("id")===df3("id")
////
////    val joinedf=df1.join(broadcast(df2),condition,jointype1)
////
////
////     joinedf.show()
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
////    print("number of partitions ", data.rdd.getNumPartitions)
//
//
////  val df6= data.coalesce(4)
////
////    print("number of partitions ", df6.rdd.getNumPartitions)
//
//
//
//
//
//////        def addRowNumberByDept(df: DataFrame): DataFrame = {
////          val window=Window.partitionBy("department").orderBy(desc("salary"),asc("name"))
////          val df2=df.select(col("name"),col("department"),col("salary"),row_number().over(window).alias("max_salary"))
////            .filter(col("max_salary")<=2)
////            .drop(col("max_salary"))
////
//////        }
////
////
////
////      addRowNumberByDept(data).show()
//
//
//
////    val window=Window.partitionBy("department").orderBy(desc("salary"),asc("name"))
////    val df2=data.select(col("name"),col("department"),col("salary"),row_number().over(window).alias("max_salary"))
////      .filter(col("max_salary")<=2)
////      .drop(col("max_salary")).persist(StorageLevel.MEMORY_AND_DISK_SER)
//
//
//
//
////
////   val df4= df2.coalesce(50)
////
////   val df3=df4.rdd.getNumPartitions
////
////    print(df3)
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
////    val input=args(0)
////
////    val output=args(1)
////
////
////    val df=spark.read
////      .format("csv")
////      .option("header","true")
////      .option("path",input)
////      .load()
////
////    df.write
////    .format("csv")
////      .option("header","true")
////      .option("path",output)
////      .save()
//
//
//
//
//
////    import spark.implicits._
//
////    val df = Seq(("2023-10-07", null), (null, "2023-10-08")).toDF("date1", "date2")
////    df.show()
////    val filledDf = df.withColumn("date1", coalesce(col("date1"), lit("2023-01-01")))
////      .withColumn("date2", when($"date2".isNull, lit("2023-12-31")).otherwise($"date2"))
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
////
////    val window=Window.partitionBy("Category")
////
////
////    val df=salesData.select(col("Product"),col("Category"),col("Revenue"),sum("Revenue").over(window).alias("details"))
////
//
////   df.show()
//
//
//
////    val ratingData = Seq(
////      ("User1", "Movie1", 4.5),
////      ("User1", "Movie2", 3.5),
////      ("User1", "Movie3", 2.5),
////      ("User1", "Movie4", 4.0),
////      ("User1", "Movie5", 3.0),
////      ("User1", "Movie6", 4.5),
////      ("User2", "Movie1", 3.0),
////      ("User2", "Movie2", 4.0),
////      ("User2", "Movie3", 4.5),
////      ("User2", "Movie4", 3.5),
////      ("User2", "Movie5", 4.0),
////      ("User2", "Movie6", 3.5)
////    ).toDF("User", "Movie", "Rating")
//
//
//
////
////    def addRowNumberByDept(df: DataFrame): DataFrame = {
////      val window = Window.orderBy(col("Rating"))
////      ratingData.select(col("User"), col("Movie"), col("Rating"), lag(col("Rating"), 1).over(window).alias("lead"))
////
////    }
////
////
////    val df2=addRowNumberByDept(ratingData)
////    df2.show()
//
//
////    +-----+-------+------+----------+
////    |IT_ID|IT_Name| Price| PriceDate|
////    +-----+-------+------+----------+
////    |	1| KitKat|1000.0|2021-01-01|
////      |	1| KitKat|2000.0|2021-01-02|
////      |	1| KitKat|1000.0|2021-01-03|
////      |	1| KitKat|2000.0|2021-01-04|
////      |	1| KitKat|3000.0|2021-01-05|
////      |	1| KitKat|1000.0|2021-01-06|
//
//
////     val data=List(
////       (1,"kitkat",1000.0,"2021-01-01"),
////
////       (2,"kitkat",2000.0,"2021-01-02"),
////       (3,"kitkat",1000.0,"2021-01-03"),
////       (4,"kitkat",2000.0,"2021-01-04"),
////       (5,"kitkat",3000.0,"2021-01-05"),
////       (6,"kitkat",1000.0,"2021-01-06")
////
////     ).toDF("id","name","price","date")
////
////
////
////    def addRowNumberByDept(df: DataFrame): DataFrame = {
////      val window = Window.orderBy(col("date"))
////      df.select(col("id"),col("name"),col("price"),lag(col("price"),1).over(window),col("price")-lag(col("price"), 1).over(window).alias("difference"))
////
////    }
////
////
////    val df2=addRowNumberByDept(data)
////    df2.show()
////
//
////    def addRowNumberByDept(df: DataFrame): DataFrame = {
////      val windowSpec = Window.partitionBy("department").orderBy(col("score").desc)
////      df.withColumn("row_number", row_number().over(windowSpec))
////    }
//
//
//
//
//
//
//
//  }
//
//
//}
