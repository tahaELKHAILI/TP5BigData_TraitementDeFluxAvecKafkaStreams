import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.KStream;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

public class KafkaStreamAPP {
    public static void main(String[] args) {

        // Kafka Topics
        String inputTopic = "text-input";
        String cleanOutTextTopic = "text-clean";
        String deadLetterTextTopic = "text-dead-letter";

        // Configuration
        Properties props = new Properties();
        props.put("application.id", "kafka-streams-app");
        props.put("bootstrap.servers", "localhost:9092");
        props.put("default.key.serde", "org.apache.kafka.common.serialization.Serdes$StringSerde");
        props.put("default.value.serde", "org.apache.kafka.common.serialization.Serdes$StringSerde");

        // Data stream
        StreamsBuilder streamsBuilder = new StreamsBuilder();
        KStream<String, String> inputStream = streamsBuilder.stream(inputTopic);

        // Transformation

        //Stream clean up

        KStream<String, String> cleanedInputStream = inputStream.mapValues(
                value -> {
                    if (value == null) return null;
                    return value.trim() //remove the spaces in start and end
                            .replaceAll("\\s+"," ") //remove multiple spances
                            .toUpperCase(); //set to uppertext
                }
        );

        // List of diallowed words
        // Stream get sent to text-dead-letter topic
        List<String> illegalWords = new ArrayList<>(List.of("HACK", "SPAM", "XXX"));

        cleanedInputStream.split()
                // Check for empty
                .branch((key, value) -> value == null || value.isEmpty(),
                        Branched.withConsumer(stream -> stream.to(deadLetterTextTopic)))
                // Illegal word
                .branch((key, value) -> illegalWords.stream().anyMatch(value::contains),
                        Branched.withConsumer(stream -> stream.to(deadLetterTextTopic)))
                // Length more than 100
                .branch(((key, value) -> value.length()>100),
                        Branched.withConsumer(stream -> stream.to(deadLetterTextTopic)))
                // Valid input
                .defaultBranch(
                        Branched.withConsumer(stream -> stream.to(cleanOutTextTopic))
                );

        // Start Kafka stream app
        KafkaStreams streams = new KafkaStreams(streamsBuilder.build(), props);
        streams.start();;

        // Close stream
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
