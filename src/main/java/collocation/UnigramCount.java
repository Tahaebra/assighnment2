package collocation;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class UnigramCount {

    /* ---------- Mapper ---------- */
    public static class MapperClass
            extends Mapper<Text, Text, Text, LongWritable> {

        @Override
        protected void map(Text key, Text value, Context context)
                throws IOException, InterruptedException {

            // key   = unigram (word)
            // value = year \t count
            String[] parts = value.toString().split("\t");
            if (parts.length < 2) return;

            int year = Integer.parseInt(parts[0]);
            long count = Long.parseLong(parts[1]);

            int startDecade = (year / 10) * 10;
            String decade = startDecade + "-" + (startDecade + 9);

            // output: word \t decade -> count
            context.write(
                new Text(key.toString() + "\t" + decade),
                new LongWritable(count)
            );
        }
    }

    /* ---------- Reducer ---------- */
    public static class ReducerClass
            extends Reducer<Text, LongWritable, Text, LongWritable> {

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {

            long sum = 0;
            for (LongWritable v : values) {
                sum += v.get();
            }
            context.write(key, new LongWritable(sum));
        }
    }
}