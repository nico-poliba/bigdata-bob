package CategoryAvg;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class CategoryAvgReducer extends Reducer<Text, LongWritable, Text, DoubleWritable> {

    private String bestCategory = null;
    private double maxAverageViews = -1.0;

    @Override
    public void reduce(Text key, Iterable<LongWritable> values, Context context)
            throws IOException, InterruptedException {
        long sumViews = 0;
        long count = 0;

        for (LongWritable val : values) {
            sumViews += val.get();
            count++;
        }

        if (count > 0) {
            double avgViews = (double) sumViews / count;
            if (avgViews > maxAverageViews) {
                maxAverageViews = avgViews;
                bestCategory = key.toString();
            }
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // Nota: funziona in modo esatto con 1 reducer (job.setNumReduceTasks(1)),
        // come mostrato negli esempi delle slide.
        if (bestCategory != null) {
            context.write(new Text(bestCategory), new DoubleWritable(maxAverageViews));
        }
    }
}