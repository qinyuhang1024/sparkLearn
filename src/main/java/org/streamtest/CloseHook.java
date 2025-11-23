package org.streamtest;

import org.apache.spark.streaming.api.java.JavaStreamingContext;

public class CloseHook implements  Runnable{
    private JavaStreamingContext javaStreamingContext=null;
    public CloseHook(JavaStreamingContext javaStreamingContext) {
        this.javaStreamingContext=javaStreamingContext;
    }

    @Override
    public void run() {
        boolean  flag=false;
        try
        {
            while(true)
            {
                Thread.sleep(5000);
                flag=getCloseFlag();
                if(flag)
                {
                    //javaStreamingContext.stop();强制关闭
                    //javaStreamingContext.close();强制关闭
                    javaStreamingContext.stop(true,true);//参数使用优雅关闭和是否关闭SparkContext
                }
            }

        }
        catch(Exception e)
        {
            e.printStackTrace();
        }

    }
    public boolean getCloseFlag()
    {
        //从外界获取关闭信号
        //mysql,redis,hdfs种标记数据

        return false;
    }
}
