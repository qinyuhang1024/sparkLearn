package org.sqltest;

import com.oracle.jrockit.jfr.DataType;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.types.DataTypes;

import static org.apache.spark.sql.functions.udf;

public class TestUDF {
    public static void main(String[] args) {
        SparkSession spark=sparkUtils.getSparkSession2();
        Dataset<Row> lineRdd=spark.read().json("data/user.json");
        lineRdd.createOrReplaceTempView("user");
        spark.udf().register("addName",new UDF1<String,String>()
        {

            @Override
            public String call(String s) throws Exception {
                return "Name: "+s;
            }
        }, DataTypes.StringType);
        spark.sql("select addName(name) from user").show();
        spark.close();

    }
    public UserDefinedFunction createudf()
    {
        UserDefinedFunction addName=udf((String s)->"Name: "+s,DataTypes.StringType);
        UserDefinedFunction addName1=udf(new UDF1<String,String>()
        {


            @Override
            public String call(String s) throws Exception {
                return "Name: "+s;
            }
        },DataTypes.StringType);
        return addName;
    }
}
