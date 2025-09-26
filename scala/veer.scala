import scala.util.control.Breaks.break

object veer {
  def main(args: Array[String]): Unit = {



    var arr=Array(1,2,3,4,5,6,7,8,9)

    var arr1=Array(10,20,30,40,50,60,70,80)
    var j=0
    var k=0
    var l=0
    var n=arr.length
    var n1=arr1.length
    var n3=n+n1
    var arr2=new Array[Int](arr.length+arr1.length)

    for(i<-0 until n+n1 ){

      if(arr(j)<arr1(k) && (j==n-1)){

        arr2(l)=arr(j)
        j=j+1


      }
      else{
      print(l)

       arr2(l)=arr1(k)
        k=k+1


      }
      l=l+1
    }

    for(i<-0 until arr2.length){

      println(arr2(i))
    }


//    var n=arr.length
//    var j=0
//    var k=n-1
//
//    for (i<-0 until n/2){
//
//      arr(j)=arr(j)^arr(k)
//      arr(k)=arr(j)^arr(k)
//      arr(j)=arr(j)^arr(k)
//      j=j+1
//      k=k-1
//
//    }
//
//    for(i<-0 until arr.length){
//      print(arr(i)+" ")
//    }




//
//    var target=100
//    var n=arr.length
//    var left=0
//
//    var right=arr.length-1
//
//
//    for(i<-0 until n/2){
//
//      if(arr(left)+arr(right)==target)
//      {
//        println(arr(left),arr(right))
//
//        left=left+1
//        right=right-1
//
//      }
//      else if (arr(left)+arr(right)<target)
//      {
//        left=left+1
//      }
//      else{
//        right=right-1
//
//      }
//
//    }























    //    val arr=Array(1,3,2,5)
//
//    val n=5
//   var sum=0
//    var sum1=0
//
////    var xor1=0
////    var xor2=0
//
//
//
//    for(i<-1 to n){
//    sum=sum+i
//    }
//
//    for(i<-0 until arr.length){
//     sum1=sum1+arr(i)
//    }
//
//    val missingnumber=sum-sum1
//
//    print(missingnumber)


  }}






//
//    for(i<-0 until arr.length){
//     var count=0;
//
//
//   for(j<-0 until arr.length){
//
//
//       if(arr(i)==arr(j)){
//
//         count=count+1
//       }
//
//   }
//
//    }
//
//    println(arr(i)+":"+count)
//
//
////    1)frequency of each number
////      10:3
////      20:2
////      30:1
////       40:1
////       50:1
////       60:1
////
////    2)display dupliacte numbers
////
////
////    3)display only unique values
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
////  var tgsum=100
////
////    for(i<-0 until arr.length){
////
////      for(j<-i+1 until arr.length){
////
////        if(arr(i)+arr(j)==tgsum){
////          print(arr(i),arr(j))
////        }
////      }
////    }
//
//
////
////var a=0
////    println(a)
////
////    var b=1
////    println(b)
////
////    for(i<-1 to 10){
////
////      var c=a+b
////      println(c)
////      a=b
////      b=c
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
////  var arr=Array(10,20,30,40,50,60)
////
//////    print(arr(2))
////
////
//////  for(i<-0 until arr.length){
//////    println(arr(i))
//////
//////  }
////
////
////
////    for(i<-arr.length-1 to 0 by -1){
////      println(arr(i))
////
////    }
//
////
////print("enter the input ")
//// var size=scala.io.StdIn.readInt()
////
////
////    var arr=new Array[Int](size)
////
////
////    println("eneter the array elements ")
////
////    for(i<-0 until size){
////      println("enter the array element at "+ i +"th index:")
////      arr(i)=scala.io.StdIn.readInt()
////    }
////
////
////   var sum=0;
////
////
////   for(i<-0 until size){
////
////     sum=sum+arr(i)
////   }
////
////    println("sum of arrray elemenets :",sum)
//
////    println("print the array elements which we have entered")
////
////    for(i<-0 until size){
////
////     println(arr(i))
////    }
//
//
////var n=5;
////    var c1=0;
////for(i <- 1 to 100){
////  var num=i;
////  var count=0;
////
////
////  for(j<-1 to num){
////   if(num%j==0){
////     count=count+1
////   }
////
////  }
////  if(count==2){
////    c1=c1+1
////    if(c1==n){
////      print(num)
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
////val num=21
////    var count=0
////
////for(i<-1 to num){
////
////  if(num%2==0){
////    count=count+1
////  }
////
////}
////
////if(count==2){
////
//// print("prime number")
////}else{
////
////  print("not a prime number")
////}
////
//
//
////
////    var a=10
////    var b=20
////
////
////    a=a^b
////    b=a^b
////    a=a^b
////
////
////    print(a)
////     print(b)
//
//
//
////    var num=222
////    var og=num;
////    var rem=0
////    var rev=0;
////
////    while(num!=0){
////
////      rem=num%10
////      rev=rev+rem
////      num=num/10
////
////    }
////
////   println(rev)
//
////   if(rev==og){
////     println("palindrome number ")
////   }else{
////
////     println("its not a palindrome number")
////   }
//
//
//
//
//  }
//}
//
//
////1   to 100
////
////2  3  5  7  11 13