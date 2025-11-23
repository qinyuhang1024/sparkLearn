package org.sqltest;

import org.apache.spark.sql.*;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.types.DataTypes;
import org.model.User;

import static org.apache.spark.sql.functions.udaf;

public class TestUdfa {
    public static void main(String[] args) {
        SparkSession spark=sparkUtils.getSparkSession2();
        Dataset<Row> lineRdd=spark.read().json("data/user.json");
        lineRdd.createOrReplaceTempView("user");
        spark.udf().register("myavg",udaf(new MyAverage(), Encoders.bean(User.class)));
        spark.sql("select myavg(age) from user").show();
        spark.close();
    }

}
