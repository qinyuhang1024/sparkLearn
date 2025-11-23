package org.sqltest;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.*;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.api.java.UDF2;
import org.apache.spark.sql.types.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.spark.sql.functions.*;

public class TestSparkSQL {
    public static SparkSession spark =SparkSession.builder().appName("test").master("local[*]").getOrCreate();
    public static void main(String[] args) {
    //readFromJson();
        makeSchema();
        testRowToDataFrame();
        JavaToDataSet();
        JavaToDataFrame();
        RDDTODataFrame();
        RDDToDataSet();
        ParquetToDataFrame();
        testDataFrameOperations();
        testUDF1();
        testUDF2();

    }
    public static void readFromJson()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Create DataFrame from JSON")
                .master("local[*]")
                .getOrCreate();
        String jsonPath = "data/users.json";
        Dataset<Row> jsonDF=spark.read().json(jsonPath);
        System.out.println("=== 从 JSON 文件读取的 DataFrame ===");
        jsonDF.show();
        jsonDF.printSchema();

        jsonDF.select("name", "age", "city")
                .filter("age > 25")
                .withColumn("age_group",
                        when(col("age").lt(30), "20s")
                                .when(col("age").lt(40), "30s")
                                .otherwise("40+"))
                .show();
        spark.stop();
    }
    public static StructType makeSchema()
    {
        //StructType schema=new StructType();
        List<StructField> fields=new ArrayList<>();
        fields.add(new StructField("id", DataTypes.LongType,false, Metadata.empty()));
        Metadata metadata=new MetadataBuilder().putString("comment","name").build();
        fields.add(DataTypes.createStructField("name", DataTypes.StringType,false, metadata));
        //list转化为Array
        StructType schema=new StructType(fields.toArray(new StructField[0]));
        StructType schema1=DataTypes.createStructType(fields);
        System.out.println(schema);
        System.out.println(schema1);
        return schema;
    }
    public static void testRowToDataFrame() {
        Row row = RowFactory.create(1L, "zhangsan");
        List<Row> rows = new ArrayList<>();
        rows.add(row);
        StructType schema = makeSchema();
        Dataset<Row> df =spark.createDataFrame(rows,schema);
        df.show();
    }

    public static void JavaToDataSet()
    {
        List<Person> personList = Arrays.asList(
                new Person("UserA", 20),
                new Person("UserB", 30)
        );
        // Encoders.bean() 是核心，它告诉 Spark 如何把 Java 对象解析成表结构
        Dataset<Row> df=spark.createDataFrame(personList,Person.class);
        df.show();
        Dataset<Person> dfFromList =spark.createDataset(personList,Encoders.bean(Person.class));
        dfFromList.show();
        Dataset<String> dfFromList1=dfFromList.map(new MapFunction<Person, String>() {
            @Override
            public String call(Person value) throws Exception {
                return value.getName()+value.getAge();
            }
        },Encoders.STRING());
        dfFromList1.show();

    }
    public static void JavaToDataFrame()
    {
        List<Person> personList = Arrays.asList(
                new Person("UserA", 20),
                new Person("UserB", 30)
        );
        // Encoders.bean() 是核心，它告诉 Spark 如何把 Java 对象解析成表结构
        Dataset<Row> df=spark.createDataFrame(personList,Person.class);
        df.show();
        Dataset<String> df1=df.map(new MapFunction<Row, String>() {
            @Override
            public String call(Row value) throws Exception {
                return value.getInt(0)+value.getString(1);
            }
        },Encoders.STRING());
        df1.show();

    }
    public static void RDDTODataFrame()
    {
        List<Person> personList = Arrays.asList(
                new Person("UserA", 20),
                new Person("UserB", 30)
        );
        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());
        JavaRDD<Person> rdd = jsc.parallelize(personList);

        // 转换
        Dataset<Person> dsFromRDD = spark.createDataset(rdd.rdd(), Encoders.bean(Person.class));
        Dataset<Row> dsFromRDD1 = spark.createDataFrame(rdd.rdd(), Person.class);

        System.out.println("--- B. 来自 RDD ---");
        dsFromRDD.show();
        dsFromRDD1.show();
        dsFromRDD.write().mode(SaveMode.Overwrite).parquet("data/personTest.parquet");

    }
    public static void RDDToDataSet()
    {

    }
    public static void ParquetToDataFrame()
    {
        Dataset<Row> dfFromParquet = spark.read().parquet("data/personTest.parquet");

        // 如果你想把它转成带类型的 Dataset<Person>，这样做：
        Dataset<Person> dsFromParquet = dfFromParquet.as(Encoders.bean(Person.class));

        System.out.println("--- C. 来自 Parquet 文件 ---");
        dsFromParquet.show();

    }
    public static void HiveToDataFrame()
    {
        spark.sql("DROP TABLE IF EXISTS student_hive");
        spark.sql("CREATE TABLE student_hive (name STRING, age INT)");
        spark.sql("INSERT INTO student_hive VALUES ('HiveUser', 99)");

        Dataset<Row> dfFromHiveSql=spark.sql("SELECT * FROM student_hive");

        Dataset<Row> dfFromHiveTable=spark.table("student_hive");
        dfFromHiveSql.show();
        dfFromHiveSql.createOrReplaceTempView("student_hive_sql");
        Dataset<Row> result=spark.sql("SELECT * FROM student_hive_sql");
        result.show();
    }

    public static void testDataFrameOperations()
    {
        List<Row> data = Arrays.asList(
                RowFactory.create(1, "Jack", 5000, "IT"),
                RowFactory.create(2, "Tom", 8000, "IT"),
                RowFactory.create(3, "Rose", 12000, "HR"),
                RowFactory.create(4, "Mike", 4000, "Sales")
        );
        StructType schema=new StructType()
                .add("id", DataTypes.IntegerType)
                .add("name", DataTypes.StringType)
                .add("salary", DataTypes.IntegerType)
                .add("department", DataTypes.StringType);
        Dataset<Row> df=spark.createDataFrame(data,schema);
        System.out.println("原始数据");
        Dataset<Row> dfSelect=df.select(col("name"),col("salary"));
        System.out.println("select 测试");
        dfSelect.show();


        Dataset<Row> dfFilterObj=df.filter(col("salary").gt(6000));

        Dataset<Row> dfFilterSql=df.filter("salary > 6000 and department ='IT'");

        System.out.println("filter 测试");
        dfFilterObj.show();
        //============================================
        // withColumn("列名", "计算逻辑Column对象")
        // 如果"列名"已存在，则是修改；如果不存在，则是新增。

        // 场景：想加一列 "annual_salary" (年薪 = 月薪 * 12)
        Dataset<Row> dfAddCol = df.withColumn("annual_salary",col("salary").multiply(12));
        // 场景：给每个人加一个标签常量列 "company"，值全是 "XSimple_Inc"
        // 注意：不能直接传字符串 "XSimple_Inc"，必须用 lit() 包装成常量列
        Dataset<Row> dfAddCol2=df.withColumn("company",lit("XSimple_Inc"));
        System.out.println("withColumn 测试");
        dfAddCol.show();
        dfAddCol2.show();

        // ============================================
        // 5. 条件逻辑 (when / otherwise)
        // ============================================
        // 场景：根据薪水打标签。
        // 如果 < 5000 -> "Junior" (初级)
        // 如果 >= 5000 且 <= 10000 -> "Senior" (高级)
        // 否则 -> "Expert" (专家)
        Dataset<Row> dfWhen= df.withColumn("level",when(col("salary").lt(5000),"Junior").when(col("salary").geq(5000).and(col("salary").leq(10000)),"Senior").otherwise("Expert"));
        System.out.println("--- when/otherwise: 增加职级标签 ---");
        dfWhen.show();
        // ============================================
        // 6. 重命名列 (withColumnRenamed)
        // ============================================
        Dataset<Row> dfRename=df.withColumnRenamed("department","dept");

        // ============================================
        // 7. 删除列 (drop)
        // =====================================
        //=======
        // 场景：删除 "id" 列，它是隐私
        Dataset<Row> dfDrop=df.drop("id");

        System.out.println("--- drop: 删除隐私列 ---");
        dfDrop.show();

        Dataset<Row> result=df.filter(col("salary").gt(4000))
                .withColumnRenamed("dept","department")
                .withColumn("bonus",col("salary").multiply(0.1))
                .drop("id");
    }

    public static void testDataFrameSQL()
    {
        List<Row> data = Arrays.asList(
                RowFactory.create(1, "Jack", 5000, "IT"),
                RowFactory.create(2, "Tom", 8000, "IT"),
                RowFactory.create(3, "Rose", 12000, "HR"), // 注意：这里的Rose部门是HR
                RowFactory.create(4, "Mike", 4000, "Sales")
        );

        StructType schema = new StructType()
                .add("id", DataTypes.IntegerType)
                .add("name", DataTypes.StringType)
                .add("salary", DataTypes.IntegerType)
                .add("dept", DataTypes.StringType);

        Dataset<Row> df = spark.createDataFrame(data, schema);
        System.out.println("--- 原始数据 ---");
        df.show();

        // 【核心操作】将 DataFrame 注册为一个临时视图
        // createOrReplaceTempView 会创建一个 SESSION 范围的临时表，随 Session 结束而消失
        df.createOrReplaceTempView("employees");

        // ============================================
        // 1. 选择特定的列
        // ============================================
        Dataset<Row> selectedCols = spark.sql("SELECT name, salary FROM employees");
        System.out.println("--- SQL: 选择 name, salary ---");
        selectedCols.show();

        // ============================================
        // 2. 过滤列 (WHERE)
        // ============================================
        Dataset<Row> filteredRows = spark.sql("SELECT * FROM employees WHERE salary > 6000 AND dept = 'IT'");
        System.out.println("--- SQL: 过滤 salary > 6000 且部门是 IT 的人 ---");
        filteredRows.show();

        // ============================================
        // 3. 新增列 (SELECT ... AS ...)
        // ============================================
        Dataset<Row> addedCol = spark.sql("SELECT *, salary * 12 AS annual_salary FROM employees");
        System.out.println("--- SQL: 新增 annual_salary 列 ---");
        addedCol.show();

        // ============================================
        // 4. 重命名列 (SELECT old_name AS new_name)
        // ============================================
        Dataset<Row> renamedCol = spark.sql("SELECT id, name AS employee_name, salary, dept AS department FROM employees");
        System.out.println("--- SQL: 重命名 name 为 employee_name, dept 为 department ---");
        renamedCol.show();

        // ============================================
        // 5. 条件逻辑 (CASE WHEN)
        // ============================================
        Dataset<Row> conditionalCol = spark.sql(
                "SELECT *, " +
                        "  CASE " +
                        "    WHEN salary < 5000 THEN 'Junior' " +
                        "    WHEN salary >= 5000 AND salary <= 10000 THEN 'Senior' " +
                        "    ELSE 'Expert' " +
                        "  END AS level " +
                        "FROM employees"
        );
        System.out.println("--- SQL: 添加 level 列 (CASE WHEN) ---");
        conditionalCol.show();

        // ============================================
        // 6. 删除列
        // ============================================
        // 在 SQL SELECT 语句中，你不是“删除”列，而是“不选择”它们。
        // 如果想删除 id 列，就不要在 SELECT 后面写 id。
        Dataset<Row> droppedCol = spark.sql("SELECT name, salary, dept FROM employees");
        System.out.println("--- SQL: 删除了 id (通过不选择) ---");
        droppedCol.show();

        // ============================================
        // 复杂 SQL 操作示例
        // ============================================
        // 场景：按部门统计平均薪水
        Dataset<Row> avgSalaryByDept = spark.sql("SELECT dept, AVG(salary) AS avg_salary FROM employees GROUP BY dept");
        System.out.println("--- SQL: 按部门统计平均薪水 ---");
        avgSalaryByDept.show();

        spark.stop();
    }

    public static void testUDF1()
    {
        List<Row> data = Arrays.asList(
                RowFactory.create(1, "Spark SQL"),
                RowFactory.create(2, "XSimple AI"),
                RowFactory.create(3, "Java UDF")
        );

        StructType schema = new StructType()
                .add("id", DataTypes.IntegerType)
                .add("text", DataTypes.StringType);

        Dataset<Row> df = spark.createDataFrame(data, schema);
        df.createOrReplaceTempView("texts");
        System.out.println("--- 原始数据 ---");
        df.show();

        // ===========================================
        // 方法一：使用 Lambda 表达式直接引用静态方法
        // 这是最常见和推荐的方式
        // ===========================================

        // 注册 reverseString UDF
        // UDF1 的 `call` 方法的实现，直接调用 MyStringFunctions.reverseString 静态方法
        spark.udf().register("my_reverse",(UDF1<String,String>) MyStringFunctions::reverseString,DataTypes.StringType);
        System.out.println("--- SQL UDF: reverseString (通过方法引用) ---");
        spark.sql("SELECT id, text, my_reverse(text) AS reversed_text FROM texts").show();

        // 注册 censorVowels UDF
        spark.udf().register(
                "censor_vowels",
                (UDF1<String, String>) MyStringFunctions::censorVowels, // 方法引用
                DataTypes.StringType
        );
        System.out.println("--- SQL UDF: censorVowels (通过方法引用) ---");
        spark.sql("SELECT id, text, censor_vowels(text) AS censored_text FROM texts").show();

    }
    public static void testUDF2()
    {
        Dataset<Row> users = spark.createDataFrame(Arrays.asList(
                RowFactory.create("user1", "alice@example.com", "1990-01-15"),
                RowFactory.create("user2", "invalid-email", "1995-13-45"), // 无效数据
                RowFactory.create("user3", "bob@company.com", "1985-07-22"),
                RowFactory.create("user4", "charlie@test", "2000-02-30")  // 无效数据
        ), new StructType(new StructField[]{
                new StructField("user_id", DataTypes.StringType, false, Metadata.empty()),
                new StructField("email", DataTypes.StringType, false, Metadata.empty()),
                new StructField("birth_date", DataTypes.StringType, false, Metadata.empty())
        }));
        UDF1<String,Boolean> emailValidationUDF =new UDF1<String, Boolean>() {
            @Override
            public Boolean call(String email) throws Exception {
                if (email == null) return false;
                String emailRegex = "^[A-Za-z0-9+_.-]+@(.+)$";
                return email.matches(emailRegex);
            }
        }
        UDF1<String, Boolean> dateValidationUDF = new UDF1<String, Boolean>() {
            @Override
            public Boolean call(String dateStr) throws Exception {
                if (dateStr == null) return false;
                try {
                    java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd");
                    sdf.setLenient(false);
                    sdf.parse(dateStr);
                    return true;
                } catch (Exception e) {
                    return false;
                }
            }
        };

        UDF2<String, String, String> dataQualityUDF = new UDF2<String, String, String>() {
            @Override
            public String call(String email, String birthDate) throws Exception {
                boolean validEmail = emailValidationUDF.call(email);
                boolean validDate = dateValidationUDF.call(birthDate);

                if (validEmail && validDate) return "High";
                else if (validEmail || validDate) return "Medium";
                else return "Low";
            }
        };

        // 注册 UDF
        spark.udf().register("is_valid_email", emailValidationUDF, DataTypes.BooleanType);
        spark.udf().register("is_valid_date", dateValidationUDF, DataTypes.BooleanType);
        spark.udf().register("data_quality", dataQualityUDF, DataTypes.StringType);

        Dataset<Row> validatedData=users
                .withColumn("valid_email",callUDF("is_valid_email",col("email")))
                .withColumn("valid_date",callUDF("is_valid_date",col("birth_date")))
                .withColumn("data_quality",callUDF("data_quality",col("email"),col("birth_date")));
        validatedData.show();
        spark.stop();

    }
}
