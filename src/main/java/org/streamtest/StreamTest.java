package org.streamtest;

import javafx.util.Duration;
import org.apache.spark.SparkConf;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaPairDStream;
import org.apache.spark.streaming.api.java.JavaReceiverInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import scala.Tuple2;

import java.util.Arrays;

public class StreamTest {
    public static void main(String[] args) throws InterruptedException {
        SparkConf conf=new SparkConf();
        conf.setMaster("local");
        conf.setAppName("streamtest");
        JavaStreamingContext jsc=new JavaStreamingContext(conf, Durations.seconds(1));
        JavaReceiverInputDStream<String> lines=jsc.socketTextStream("localhost",9999);
        JavaDStream<String> words=lines.flatMap(line-> Arrays.asList(line.split(" ")).iterator());
        JavaPairDStream<String, Integer> pairs = words.mapToPair(s -> new Tuple2<>(s, 1));
        JavaPairDStream<String, Integer> wordCounts = pairs.reduceByKey((i1, i2) -> i1 + i2);
        wordCounts.print();

        jsc.start();
        jsc.awaitTermination();
        jsc.stop(false);
    }
}
