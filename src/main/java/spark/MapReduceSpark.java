package spark;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.*;
import java.util.stream.Collectors;

public class MapReduceSpark {
    private JavaSparkContext sc;
    private  final   String filePath =   "src/main/resources/words.txt";
    public MapReduceSpark(JavaSparkContext sc) {
        this.sc = sc;
    }

    // Task 4.1a: WordCount
    public void wordCount() {
        JavaRDD<String> lines = sc.textFile(filePath);
        
        JavaPairRDD<String, Integer> wordCounts = lines
            .flatMap(line -> Arrays.asList(line.split("\\s+")).iterator())
            .map(word -> word.replaceAll("[,.?!;]", "").toLowerCase())
            .filter(word -> !word.isEmpty())
            .mapToPair(word -> new Tuple2<>(word, 1))
            .reduceByKey((a, b) -> a + b);
        
        List<Tuple2<String, Integer>> top10 = wordCounts
            .mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
            .sortByKey(false)
            .mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
            .take(10);
        
        System.out.println("=== Top 10 Word Counts ===");
        for (Tuple2<String, Integer> tuple : top10) {
            System.out.println(tuple._1 + ": " + tuple._2);
        }
    }

    // Task 4.1b: Longest Words
    public void longestWords() {
        JavaRDD<String> lines = sc.textFile(filePath);
        
        JavaPairRDD<Integer, String> wordsByLength = lines
            .flatMap(line -> Arrays.asList(line.split("\\s+")).iterator())
            .map(word -> word.replaceAll("[,.?!;]", "").toLowerCase())
            .filter(word -> !word.isEmpty())
            .mapToPair(word -> new Tuple2<>(word.length(), word))
            .distinct();
        
        List<Tuple2<Integer, String>> longest10 = wordsByLength
            .sortByKey(false)
            .take(10);
        
        System.out.println("\n=== Top 10 Longest Words ===");
        for (Tuple2<Integer, String> tuple : longest10) {
            System.out.println(tuple._2 + " (length: " + tuple._1 + ")");
        }
    }

    // Task 4.1c: Average Word Length
    public void averageWordLength() {
        JavaRDD<String> lines = sc.textFile(filePath);
        
        JavaPairRDD<Integer, Integer> lengthCount = lines
            .flatMap(line -> Arrays.asList(line.split("\\s+")).iterator())
            .map(word -> word.replaceAll("[,.?!;]", "").toLowerCase())
            .filter(word -> !word.isEmpty())
            .mapToPair(word -> new Tuple2<>(word.length(), 1));
        
        int totalLength = lengthCount
            .map(tuple -> tuple._1)
            .reduce((a, b) -> a + b);
        
        long wordCount = lengthCount.count();
        
        double average = (double) totalLength / wordCount;
        
        System.out.println("\n=== Average Word Length ===");
        System.out.println("Average: " + average);
    }

    // Task 4.1d: Anagrams
    public void anagramm() {
        JavaRDD<String> lines = sc.textFile(filePath);
        
        JavaPairRDD<String, Iterable<String>> anagrams = lines
            .flatMap(line -> Arrays.asList(line.split("\\s+")).iterator())
            .map(word -> word.replaceAll("[,.?!;]", "").toLowerCase())
            .filter(word -> !word.isEmpty())
            .distinct()
            .mapToPair(word -> {
                char[] chars = word.toCharArray();
                Arrays.sort(chars);
                String sorted = new String(chars);
                return new Tuple2<>(sorted, word);
            })
            .groupByKey();
        
        List<Tuple2<String, Iterable<String>>> anagramGroups = anagrams
            .filter(tuple -> {
                int count = 0;
                for (String s : tuple._2) {
                    count++;
                    if (count > 1) return true;
                }
                return false;
            })
            .collect();
        
        System.out.println("\n=== Anagram Groups ===");
        for (Tuple2<String, Iterable<String>> group : anagramGroups) {
            List<String> words = new ArrayList<>();
            for (String word : group._2) {
                words.add(word);
            }
            System.out.println(words);
        }
    }

    // Task 4.1e: Consecutive Words (Bigrams)
    public void consecutiveWords() {
        JavaRDD<String> lines = sc.textFile(filePath);
        
        JavaRDD<String> allWords = lines
            .flatMap(line -> Arrays.asList(line.split("\\s+")).iterator())
            .map(word -> word.replaceAll("[,.?!;]", "").toLowerCase())
            .filter(word -> !word.isEmpty());
        
        List<String> wordList = allWords.collect();
        
        List<Tuple2<String, String>> bigrams = new ArrayList<>();
        for (int i = 0; i < wordList.size() - 1; i++) {
            bigrams.add(new Tuple2<>(wordList.get(i), wordList.get(i + 1)));
        }
        
        JavaPairRDD<String, Integer> bigramCounts = sc.parallelize(bigrams)
            .mapToPair(bigram -> new Tuple2<>(bigram._1 + " " + bigram._2, 1))
            .reduceByKey((a, b) -> a + b);
        
        List<Tuple2<String, Integer>> frequentBigrams = bigramCounts
            .filter(tuple -> tuple._2 > 10)
            .mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
            .sortByKey(false)
            .mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
            .collect();
        
        System.out.println("\n=== Bigrams appearing more than 10 times ===");
        for (Tuple2<String, Integer> bigram : frequentBigrams) {
            System.out.println(bigram._1 + ": " + bigram._2);
        }
    }
}