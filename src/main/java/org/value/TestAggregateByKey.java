package org.value;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import scala.Int;
import scala.Tuple2;
import scala.Tuple4;

import java.util.Arrays;
import java.util.List;

public class TestAggregateByKey {

    public static void main(String[] args) {
        test();

    }
    public  static void test() {
        SparkSession spark = SparkSession.builder()
                .appName("AggregateByKey Basic")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 学生成绩数据: (学生姓名, 分数)
        List<Tuple2<String, Integer>> scores = Arrays.asList(
                new Tuple2<>("Alice", 85),
                new Tuple2<>("Bob", 90),
                new Tuple2<>("Alice", 92),
                new Tuple2<>("Charlie", 78),
                new Tuple2<>("Bob", 88),
                new Tuple2<>("Alice", 95)
        );

        JavaPairRDD<String, Integer> scoresRDD = jsc.parallelizePairs(scores, 2); // 2个分区
        // 使用 aggregateByKey 计算每个学生的平均分
        // 初始值: (总分, 科目数)
        // seqOp: 在分区内累加分数和计数
        // combOp: 合并不同分区的结果
        JavaPairRDD<String ,Tuple2<Integer, Integer>> avgScoresRDD = scoresRDD.aggregateByKey(
                new Tuple2<Integer,Integer>(0, 0),
                (acc,score)->new Tuple2<>(acc._1+score, acc._2+1),
                (acc1,acc2)->new Tuple2<>(acc1._1+acc2._1, acc1._2+acc2._2)
        );
        // 计算平均分
        JavaPairRDD<String, Double> avgScores = avgScoresRDD.mapValues(tuple -> (double) tuple._1 / tuple._2);

        System.out.println("每个学生的平均分:");
        avgScores.collect().forEach(tuple ->
                System.out.println(tuple._1 + ": " + tuple._2)
        );

        spark.stop();

    }
    public static void test1()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Multiple Statistics")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 销售数据: (销售员, 销售额)
        List<Tuple2<String, Double>> sales = Arrays.asList(
                new Tuple2<>("John", 1200.0),
                new Tuple2<>("Mary", 800.0),
                new Tuple2<>("John", 1500.0),
                new Tuple2<>("Bob", 500.0),
                new Tuple2<>("Mary", 600.0),
                new Tuple2<>("John", 900.0)
        );

        JavaPairRDD<String, Double> salesRDD = jsc.parallelizePairs(sales, 2);

        // 使用 aggregateByKey 同时计算总和、计数、最大值、最小值
        // 自定义统计类
        class SalesStats {
            double sum;
            int count;
            double max;
            double min;

            SalesStats(double sum, int count, double max, double min) {
                this.sum = sum;
                this.count = count;
                this.max = max;
                this.min = min;
            }

            // 添加新销售记录
            SalesStats add(double sale) {
                return new SalesStats(
                        this.sum + sale,
                        this.count + 1,
                        Math.max(this.max, sale),
                        Math.min(this.min, sale)
                );
            }

            // 合并两个统计结果
            SalesStats merge(SalesStats other) {
                return new SalesStats(
                        this.sum + other.sum,
                        this.count + other.count,
                        Math.max(this.max, other.max),
                        Math.min(this.min, other.min)
                );
            }

            @Override
            public String toString() {
                return String.format("总额: $%.2f, 次数: %d, 平均: $%.2f, 最高: $%.2f, 最低: $%.2f",
                        sum, count, sum/count, max, min);
            }
        }

        JavaPairRDD<String, SalesStats> salesStats = salesRDD.aggregateByKey(
                new SalesStats(0.0, 0, Double.MIN_VALUE, Double.MAX_VALUE), // 初始值
                (stats, sale) -> stats.add(sale),  // seqOp: 添加单个销售记录
                (stats1, stats2) -> stats1.merge(stats2) // combOp: 合并统计结果
        );

        System.out.println("销售员统计信息:");
        salesStats.collect().forEach(tuple ->
                System.out.println(tuple._1 + ": " + tuple._2)
        );

        spark.stop();
    }

    public static void test2()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Tuple Based Aggregation")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 产品评分数据: (产品ID, 评分)
        List<Tuple2<String, Integer>> ratings = Arrays.asList(
                new Tuple2<>("product1", 5),
                new Tuple2<>("product2", 4),
                new Tuple2<>("product1", 3),
                new Tuple2<>("product3", 5),
                new Tuple2<>("product2", 2),
                new Tuple2<>("product1", 4),
                new Tuple2<>("product3", 3)
        );

        JavaPairRDD<String, Integer> ratingsRDD = jsc.parallelizePairs(ratings, 2);

        // 使用 Tuple4 同时跟踪: 总分, 评分次数, 5星数量, 1星数量
        JavaPairRDD<String, Tuple2<Double, String>> productStats = ratingsRDD.aggregateByKey(
                new Tuple4<Integer, Integer, Integer, Integer>(0, 0, 0, 0), // (总分, 计数, 5星数, 1星数)
                // seqOp: 处理每个评分
                (acc, rating) -> {
                    int fiveStars = (rating == 5) ? acc._3() + 1 : acc._3();
                    int oneStars = (rating == 1) ? acc._4() + 1 : acc._4();
                    return new Tuple4<>(
                            acc._1() + rating,  // 总分
                            acc._2() + 1,       // 计数
                            fiveStars,          // 5星数量
                            oneStars            // 1星数量
                    );
                },
                // combOp: 合并分区结果
                (acc1, acc2) -> new Tuple4<>(
                        acc1._1() + acc2._1(),
                        acc1._2() + acc2._2(),
                        acc1._3() + acc2._3(),
                        acc1._4() + acc2._4()
                )
        ).mapValues(tuple -> {
            double average = (double) tuple._1() / tuple._2();
            double fiveStarRatio = (double) tuple._3() / tuple._2() * 100;
            double oneStarRatio = (double) tuple._4() / tuple._2() * 100;

            String stats = String.format("平均分: %.2f, 5星: %.1f%%, 1星: %.1f%%",
                    average, fiveStarRatio, oneStarRatio);
            return new Tuple2<>(average, stats);
        });

        System.out.println("产品评分统计:");
        productStats.collect().forEach(tuple ->
                System.out.println(tuple._1 + " -> " + tuple._2._2())
        );

        spark.stop();
    }
}
