import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.*;
import java.util.HashSet;
import java.util.Set;

public class BigramCount {

    /* ---------- Mapper ---------- */
    public static class MapperClass
            extends Mapper<Text, Text, Text, LongWritable> {

        private Set<String> stopWords = new HashSet<>();

        @Override
        protected void setup(Context context) throws IOException {
            Configuration conf = context.getConfiguration();
            String stopwordsPath = conf.get("stopwords");

            FileSystem fs = FileSystem.get(conf);
            BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(new Path(stopwordsPath)))
            );

            String line;
            while ((line = br.readLine()) != null) {
                stopWords.add(line.trim());
            }
            br.close();
        }

        @Override
        protected void map(Text key, Text value, Context context)
                throws IOException, InterruptedException {

            // key   = "word1 word2"
            // value = year \t count
            String[] words = key.toString().split(" ");
            if (words.length != 2) return;

            if (stopWords.contains(words[0]) || stopWords.contains(words[1]))
                return;

            String[] parts = value.toString().split("\t");
            if (parts.length < 2) return;

            int year = Integer.parseInt(parts[0]);
            long count = Long.parseLong(parts[1]);

            int startDecade = (year / 10) * 10;
            String decade = startDecade + "-" + (startDecade + 9);

            // output: w1 \t w2 \t decade -> count
            context.write(
                new Text(words[0] + "\t" + words[1] + "\t" + decade),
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
