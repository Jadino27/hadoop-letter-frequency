package it.unipi.hadoop;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class LetterFrequency {

    // MR1: Count number of all letters in the documents
    public static class TotalCountMapper extends Mapper<Object, Text, Text, IntWritable> {
        private final static IntWritable one = new IntWritable(1);
        private Text letter = new Text();
        private Map<String, Integer> letterCountMap;

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            letterCountMap = new HashMap<>();
        }

        public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().toLowerCase();
            StringTokenizer tokenizer = new StringTokenizer(line);
            while (tokenizer.hasMoreTokens()) {
                String word = tokenizer.nextToken();
                for (int i = 0; i < word.length(); i++) {
                    char c = word.charAt(i);
                    if (c >= 'a' && c <= 'z') { // only consider English alphabets
                        String letter = String.valueOf(c);
                        letterCountMap.put(letter, letterCountMap.getOrDefault(letter, 0) + 1);
                    }
                }
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            for (Map.Entry<String, Integer> entry : letterCountMap.entrySet()) {
                context.write(new Text(entry.getKey()), new IntWritable(entry.getValue()));
            }
        }
    }

    public static class TotalCountCombiner extends Reducer<Text, IntWritable, Text, IntWritable> {
        private IntWritable result = new IntWritable();

        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }

    public static class TotalCountReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private IntWritable totalCount = new IntWritable();
        private int sum = 0;

        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int count = 0;
            for (IntWritable val : values) {
                count += val.get();
            }
            sum += count;
            totalCount.set(count);
            context.write(key, totalCount);
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            // Write the total count to the context to be read by the next job
            context.getCounter("LetterCount", "Total").increment(sum);
        }
    }

    // MR2: Calculate the frequency of each letter
    public static class FrequencyMapper extends Mapper<Object, Text, Text, DoubleWritable> {
        private Text letter = new Text();
        private DoubleWritable count = new DoubleWritable();

        public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String[] parts = value.toString().split("\t");
            letter.set(parts[0]);
            count.set(Double.parseDouble(parts[1]));
            context.write(letter, count);
        }
    }

    public static class FrequencyReducer extends Reducer<Text, DoubleWritable, Text, Text> {
        private double totalCount = 0;

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            // Retrieve the total count from the configuration for calculating frequency
            totalCount = context.getConfiguration().getLong("totalCount", 0);
        }

        public void reduce(Text key, Iterable<DoubleWritable> values, Context context)
                throws IOException, InterruptedException {
            double sum = 0;
            for (DoubleWritable val : values) {
                sum += val.get();
            }
            double frequency = (sum / totalCount) * 100; // Convert to percentage
            String formattedFrequency = String.format("%.2f", frequency); // Format to 2 decimal places
            context.write(key, new Text(formattedFrequency + "%"));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
       // conf.set("mapreduce.input.fileinputformat.split.maxsize", "13421772");
        String[] otherArgs = args;
        if (otherArgs.length < 3) {
            System.err.println("Usage: letterfrequency <in> [<in>...] <out> <numReducers>");
            System.exit(2);
        }

        String outputDir = otherArgs[otherArgs.length - 2];
        String letterCountDir = outputDir + "/lettercount";
        String letterFrequencyDir = outputDir + "/letterfrequency";

        Job job1 = Job.getInstance(conf, "total letter count");
        job1.setJarByClass(LetterFrequency.class);
        job1.setMapperClass(TotalCountMapper.class);
        job1.setCombinerClass(TotalCountCombiner.class);
        job1.setReducerClass(TotalCountReducer.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(IntWritable.class);
        job1.setInputFormatClass(TextInputFormat.class);
        job1.setOutputFormatClass(TextOutputFormat.class);
        for (int i = 0; i < otherArgs.length - 2; ++i) {
            FileInputFormat.addInputPath(job1, new Path(otherArgs[i]));
        }
        FileOutputFormat.setOutputPath(job1, new Path(letterCountDir));
        job1.setNumReduceTasks(Integer.parseInt(otherArgs[otherArgs.length - 1])); // Set number of reducers
        job1.waitForCompletion(true);

        // Retrieve the total count from job1
        long totalCount = job1.getCounters().findCounter("LetterCount", "Total").getValue();

        // Set the total count as a configuration property for job2
        Configuration conf2 = new Configuration();
        conf2.setLong("totalCount", totalCount);

        Job job2 = Job.getInstance(conf2, "letter frequency");
        job2.setJarByClass(LetterFrequency.class);
        job2.setMapperClass(FrequencyMapper.class);
        job2.setReducerClass(FrequencyReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(DoubleWritable.class);
        job2.setInputFormatClass(TextInputFormat.class);
        job2.setOutputFormatClass(TextOutputFormat.class);
        FileInputFormat.setInputPaths(job2, new Path(letterCountDir));
        FileOutputFormat.setOutputPath(job2, new Path(letterFrequencyDir));
        job2.setNumReduceTasks(Integer.parseInt(otherArgs[otherArgs.length - 1])); // Set number of reducers
        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}

