package org.value;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.util.LongAccumulator;

import java.util.Arrays;
import java.util.List;

public class TestAccumulators {
    public static void main(String[] args)
    {

    }
    public static void testAccumulator()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Accumulator Basic")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 创建长整型累加器
        LongAccumulator totalCountAccumulator = jsc.sc().longAccumulator("totalCount");
        LongAccumulator evenCountAccumulator = jsc.sc().longAccumulator("evenCount");
        //LongAccumulator errorCountAccumulator = jsc.sc().longAccumulator("errorCount");
        LongAccumulator errorCountAccumulator=jsc.sc().longAccumulator("errorCount");

        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, -1, -2);
        JavaRDD<Integer> rdd = jsc.parallelize(data, 3);

        // 处理数据并更新累加器
        JavaRDD<Integer> processedRDD = rdd.map(number -> {
            // 总是增加总计数
            totalCountAccumulator.add(1);

            // 检查数据有效性
            if (number < 0) {
                errorCountAccumulator.add(1);
                return 0; // 对无效数据返回默认值
            }

            // 统计偶数
            if (number % 2 == 0) {
                evenCountAccumulator.add(1);
            }

            return number * 2;
        });

        // 触发计算
        List<Integer> result = processedRDD.collect();

        System.out.println("处理结果: " + result);
        System.out.println("\n统计信息:");
        System.out.println("总处理数: " + totalCountAccumulator.value());
        System.out.println("偶数数量: " + evenCountAccumulator.value());
        System.out.println("错误数据: " + errorCountAccumulator.value());

        spark.stop();
    }
}
