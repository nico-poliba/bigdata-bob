package com.bigdata;

import java.io.IOException;
import java.util.Iterator;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;

public class Reducer_job1 extends MapReduceBase
        implements Reducer<Text, Text, Text, Text> {

    private final Text outValue = new Text();

    @Override
    public void reduce(Text key, Iterator<Text> values,
            OutputCollector<Text, Text> output, Reporter reporter) throws IOException {

        boolean hasAnyRecord = false;

        String maxLikesVideoId = "";
        String maxLikesTitle = "";
        long maxLikes = Long.MIN_VALUE;
        long maxLikesDislikes = 0;

        String maxDislikesVideoId = "";
        String maxDislikesTitle = "";
        long maxDislikes = Long.MIN_VALUE;
        long maxDislikesLikes = 0;

        while (values.hasNext()) {
            String raw = values.next().toString();
            String[] parts = raw.split("\t", -1);
            if (parts.length < 4) {
                continue;
            }

            String videoId = parts[0].trim();
            String title = parts[1].trim();

            long likes;
            long dislikes;
            try {
                likes = Long.parseLong(parts[2].trim());
                dislikes = Long.parseLong(parts[3].trim());
            } catch (NumberFormatException e) {
                continue;
            }

            hasAnyRecord = true;

            if (likes > maxLikes) {
                maxLikes = likes;
                maxLikesVideoId = videoId;
                maxLikesTitle = title;
                maxLikesDislikes = dislikes;
            }

            if (dislikes > maxDislikes) {
                maxDislikes = dislikes;
                maxDislikesVideoId = videoId;
                maxDislikesTitle = title;
                maxDislikesLikes = likes;
            }
        }

        if (hasAnyRecord) {
            String summary = String.format(
                    "MAX_LIKES: [%s | %s] (likes=%d, dislikes=%d) || MAX_DISLIKES: [%s | %s] (dislikes=%d, likes=%d)",
                    maxLikesVideoId, maxLikesTitle, maxLikes, maxLikesDislikes,
                    maxDislikesVideoId, maxDislikesTitle, maxDislikes, maxDislikesLikes
            );
            outValue.set(summary);
            output.collect(key, outValue);
        }
    }
}
