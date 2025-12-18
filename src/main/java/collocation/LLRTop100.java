import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;
import java.io.IOException;
import java.util.PriorityQueue;

public class LLRTop100 {

    /* ---------- Mapper ---------- */
    public static class MapperClass
            extends Mapper<LongWritable, Text, Text, Text> {

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            // Input line:
            // w1 w2 decade c12 c1 c2 N
            String[] p = value.toString().split("\t");
            if (p.length < 7) return;

            double c12 = Double.parseDouble(p[3]);
            double c1  = Double.parseDouble(p[4]);
            double c2  = Double.parseDouble(p[5]);
            double N   = Double.parseDouble(p[6]);

            double llr = computeLLR(c12, c1, c2, N);

            // key = decade
            // value = "w1 w2\tllr"
            context.write(
                new Text(p[2]),
                new Text(p[0] + " " + p[1] + "\t" + llr)
            );
        }
    }

    /* ---------- Reducer ---------- */
    public static class ReducerClass
            extends Reducer<Text, Text, Text, Text> {

        private PriorityQueue<Pair> pq;

        @Override
        protected void setup(Context context) {
            pq = new PriorityQueue<>();
        }

        @Override
        protected void reduce(Text decade, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            for (Text v : values) {
                String[] p = v.toString().split("\t");
                double score = Double.parseDouble(p[1]);

                pq.add(new Pair(v.toString(), score));
                if (pq.size() > 100) {
                    pq.poll(); // keep only top-100
                }
            }

            while (!pq.isEmpty()) {
                context.write(decade, new Text(pq.poll().text));
            }
        }
    }

/* ---------- Partitioner Classes ---------- */

public static class DecadePartitioner
        extends org.apache.hadoop.mapreduce.Partitioner<Text, Text> {

    @Override
    public int getPartition(Text key, Text value, int numPartitions) {
        return Math.abs(key.hashCode()) % numPartitions;
    }
}

    /* ---------- Helper Classes ---------- */
    private static class Pair implements Comparable<Pair> {
        String text;
        double score;

        Pair(String t, double s) {
            text = t;
            score = s;
        }

        public int compareTo(Pair other) {
            return Double.compare(this.score, other.score);
        }
    }

    private static double computeLLR(double c12, double c1, double c2, double N) {
        double p = c2 / N;
        double p1 = c12 / c1;
        double p2 = (c2 - c12) / (N - c1);

        return 2 * (
            c12 * Math.log(p1 / p) +
            (c1 - c12) * Math.log((1 - p1) / (1 - p)) +
            (c2 - c12) * Math.log(p2 / p) +
            (N - c1 - c2 + c12) * Math.log((1 - p2) / (1 - p))
        );
    }
}
