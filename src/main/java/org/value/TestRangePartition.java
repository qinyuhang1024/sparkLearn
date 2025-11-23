package org.value;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;

import java.util.Arrays;
import java.util.List;

public class TestRangePartition {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("RangePartitioner Explained")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 创建测试数据
        List<Tuple2<Integer, String>> data = Arrays.asList(
                new Tuple2<>(15, "A"), new Tuple2<>(35, "B"), new Tuple2<>(5, "C"),
                new Tuple2<>(25, "D"), new Tuple2<>(45, "E"), new Tuple2<>(55, "F"),
                new Tuple2<>(65, "G"), new Tuple2<>(75, "H"), new Tuple2<>(85, "I")
        );

        JavaPairRDD<Integer, String> rdd = jsc.parallelizePairs(data, 3);

        // 使用 RangePartitioner 进行排序
        JavaPairRDD<Integer, String> sortedRDD = rdd.sortByKey(true, 3);

        // 查看分区情况
        System.out.println("分区数: " + sortedRDD.getNumPartitions());

        // 查看每个分区的内容
        List<Tuple2<Integer, String>>[] partitions = sortedRDD.collectPartitions(new int[]{0,1,2});
        for (int i = 0; i < partitions.length; i++) {
            System.out.println("分区 " + i + ": " + partitions[i]);
        }

        spark.stop();
    }
}
