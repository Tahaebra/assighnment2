import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class CollocationDriver {

    public static void main(String[] args) throws Exception {

        if (args.length != 5) {
            System.err.println("Usage: CollocationDriver <unigram input> <bigram input> <stopwords> <temp output> <final output>");
            System.exit(1);
        }

        String unigramInput = args[0];
        String bigramInput = args[1];
        String stopwordsPath = args[2];
        String tempOutput = args[3];
        String finalOutput = args[4];

        Configuration conf1 = new Configuration();
        Job unigramJob = Job.getInstance(conf1, "Unigram Count per Decade");
        unigramJob.setJarByClass(CollocationDriver.class);

        unigramJob.setMapperClass(UnigramCount.MapperClass.class);
        unigramJob.setReducerClass(UnigramCount.ReducerClass.class);
        unigramJob.setCombinerClass(UnigramCount.ReducerClass.class);

        unigramJob.setMapOutputKeyClass(Text.class);
        unigramJob.setMapOutputValueClass(LongWritable.class);
        unigramJob.setOutputKeyClass(Text.class);
        unigramJob.setOutputValueClass(LongWritable.class);

        unigramJob.setInputFormatClass(SequenceFileInputFormat.class);
        unigramJob.setOutputFormatClass(TextOutputFormat.class);

        SequenceFileInputFormat.addInputPath(unigramJob, new Path(unigramInput));
        TextOutputFormat.setOutputPath(unigramJob, new Path(tempOutput + "/unigram"));

        if (!unigramJob.waitForCompletion(true)) {
            System.exit(1);
        }

        Configuration conf2 = new Configuration();
        conf2.set("stopwords", stopwordsPath);
        Job bigramJob = Job.getInstance(conf2, "Bigram Count per Decade");
        bigramJob.setJarByClass(CollocationDriver.class);
         

        bigramJob.setMapperClass(BigramCount.MapperClass.class);
        bigramJob.setReducerClass(BigramCount.ReducerClass.class);
        bigramJob.setCombinerClass(BigramCount.ReducerClass.class);

        bigramJob.setMapOutputKeyClass(Text.class);
        bigramJob.setMapOutputValueClass(LongWritable.class);
        bigramJob.setOutputKeyClass(Text.class);
        bigramJob.setOutputValueClass(LongWritable.class);

        SequenceFileInputFormat.addInputPath(bigramJob, new Path(bigramInput));
        TextOutputFormat.setOutputPath(bigramJob, new Path(tempOutput + "/bigram"));

        if (!bigramJob.waitForCompletion(true)) {
            System.exit(1);
        }

        Configuration conf3 = new Configuration();
        Job llrJob = Job.getInstance(conf3, "LLR Top-100 per Decade");
        llrJob.setJarByClass(CollocationDriver.class);

        llrJob.setMapperClass(LLRTop100.MapperClass.class);
        llrJob.setReducerClass(LLRTop100.ReducerClass.class);

        llrJob.setPartitionerClass(LLRTop100.DecadePartitioner.class);
        llrJob.setNumReduceTasks(5);

        llrJob.setMapOutputKeyClass(Text.class);
        llrJob.setMapOutputValueClass(Text.class);
        llrJob.setOutputKeyClass(Text.class);
        llrJob.setOutputValueClass(Text.class);

        SequenceFileInputFormat.addInputPath(llrJob, new Path(tempOutput + "/bigram")); // input = bigram counts
        TextOutputFormat.setOutputPath(llrJob, new Path(finalOutput));

        System.exit(llrJob.waitForCompletion(true) ? 0 : 1);
    }
}
